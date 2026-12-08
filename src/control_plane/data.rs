use std::{sync::Arc, time::Duration};

use axum::{
    Json, Router,
    extract::{Path, Query, State, rejection::JsonRejection, rejection::QueryRejection},
    http::{StatusCode, header},
    middleware,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use google_cloud_storage::builder::storage::SignedUrlBuilder;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};

use super::{
    ControlPlaneService,
    admin::AdminService,
    public_api::{ApiError, ProjectPath, project_id, require_admin},
};
use crate::actor::ActorKey;

const EXPORT_LINK_LIFETIME: Duration = Duration::from_secs(15 * 60);
const HOST_TIMEOUT: Duration = Duration::from_secs(120);

pub(super) fn router(
    service: ControlPlaneService,
    admin: AdminService,
    exports: Option<Arc<Exports>>,
) -> Router {
    local_router(service, exports).route_layer(middleware::from_fn_with_state(admin, require_admin))
}

pub(super) fn local_router(service: ControlPlaneService, exports: Option<Arc<Exports>>) -> Router {
    Router::new()
        .route("/v1/projects/{project_id}/observe/data/query", get(query))
        .route(
            "/v1/projects/{project_id}/observe/data/export",
            post(export),
        )
        .with_state(DataApi {
            hosts: service.host_client(),
            service,
            exports,
        })
}

/// Where local hosts upload exports and browsers download them.
pub(super) fn local_export_router(exports: Option<&Exports>) -> Router {
    match exports {
        Some(Exports::Local(local)) => Router::new()
            .route(
                "/local-exports/{name}",
                axum::routing::put(store_local_export).get(read_local_export),
            )
            .with_state(local.clone()),
        _ => Router::new(),
    }
}

/// Where exports go: cloud storage through signed links, or a local directory in development.
pub(super) enum Exports {
    Gcs {
        bucket: String,
        signer: google_cloud_auth::signer::Signer,
    },
    S3 {
        bucket: String,
        client: aws_sdk_s3::Client,
    },
    Local(Arc<LocalExports>),
}

/// Hosts upload through the server's own address; browsers download through its public one.
pub(super) struct LocalExports {
    directory: std::path::PathBuf,
    upload_origin: String,
    download_origin: String,
    /// The route is reachable without the secret, so it takes only uploads it has issued.
    pending: std::sync::Mutex<std::collections::HashSet<String>>,
}

impl Exports {
    pub(super) fn local(
        directory: std::path::PathBuf,
        upload_origin: String,
        download_origin: String,
    ) -> Self {
        Self::Local(Arc::new(LocalExports {
            directory,
            upload_origin,
            download_origin,
            pending: Default::default(),
        }))
    }

    pub(super) fn gcs(bucket: String) -> anyhow::Result<Self> {
        Ok(Self::Gcs {
            bucket,
            signer: google_cloud_auth::credentials::Builder::default().build_signer()?,
        })
    }

    /// The link the host uploads to and the link the caller downloads from.
    async fn links(&self, actor: &ActorKey) -> anyhow::Result<(String, String)> {
        let name = format!("{}.sqlite", uuid::Uuid::new_v4());
        match self {
            Self::Local(local) => {
                local.pending.lock().unwrap().insert(name.clone());
                Ok((
                    format!("{}/local-exports/{name}", local.upload_origin),
                    format!("{}/local-exports/{name}", local.download_origin),
                ))
            }
            Self::Gcs { bucket, signer } => {
                let object = format!("exports/{}/{name}", actor.project_id);
                let bucket = format!("projects/_/buckets/{bucket}");
                let upload = SignedUrlBuilder::for_object(&bucket, &object)
                    .with_method(axum::http::Method::PUT)
                    .with_expiration(EXPORT_LINK_LIFETIME)
                    .sign_with(signer)
                    .await?;
                let download = SignedUrlBuilder::for_object(&bucket, &object)
                    .with_method(axum::http::Method::GET)
                    .with_expiration(EXPORT_LINK_LIFETIME)
                    .with_query_param(
                        "response-content-disposition",
                        format!("attachment; filename=\"{}\"", file_name(actor)),
                    )
                    .sign_with(signer)
                    .await?;
                Ok((upload, download))
            }
            Self::S3 { bucket, client } => {
                use aws_sdk_s3::presigning::PresigningConfig;
                let object = format!("exports/{}/{name}", actor.project_id);
                let upload = client
                    .put_object()
                    .bucket(bucket)
                    .key(&object)
                    .presigned(PresigningConfig::expires_in(EXPORT_LINK_LIFETIME)?)
                    .await?;
                let download = client
                    .get_object()
                    .bucket(bucket)
                    .key(&object)
                    .response_content_disposition(format!(
                        "attachment; filename=\"{}\"",
                        file_name(actor)
                    ))
                    .presigned(PresigningConfig::expires_in(EXPORT_LINK_LIFETIME)?)
                    .await?;
                Ok((upload.uri().into(), download.uri().into()))
            }
        }
    }
}

async fn store_local_export(
    State(local): State<Arc<LocalExports>>,
    Path(name): Path<String>,
    body: axum::body::Body,
) -> Result<StatusCode, ApiError> {
    use futures_util::TryStreamExt;
    if !local.pending.lock().unwrap().remove(&name) {
        return Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "not_found",
            "export upload not found",
        ));
    }
    let directory = &local.directory;
    let path = local_export(directory, &name)?;
    tokio::fs::create_dir_all(directory)
        .await
        .map_err(ApiError::internal)?;
    remove_expired_exports(directory).await;
    let mut file = tokio::fs::File::create(path)
        .await
        .map_err(ApiError::internal)?;
    let mut reader =
        tokio_util::io::StreamReader::new(body.into_data_stream().map_err(std::io::Error::other));
    tokio::io::copy(&mut reader, &mut file)
        .await
        .map_err(ApiError::internal)?;
    Ok(StatusCode::OK)
}

async fn read_local_export(
    State(local): State<Arc<LocalExports>>,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    let file = tokio::fs::File::open(local_export(&local.directory, &name)?)
        .await
        .map_err(|_| ApiError::new(StatusCode::NOT_FOUND, "not_found", "export not found"))?;
    let body = axum::body::Body::from_stream(tokio_util::io::ReaderStream::new(file));
    Ok((
        [
            (header::CONTENT_TYPE, "application/vnd.sqlite3"),
            (
                header::CONTENT_DISPOSITION,
                "attachment; filename=\"export.sqlite\"",
            ),
        ],
        body,
    )
        .into_response())
}

/// Local exports outlive their links otherwise; Cloud Storage removes them with a lifecycle rule.
async fn remove_expired_exports(directory: &std::path::Path) {
    let Ok(mut entries) = tokio::fs::read_dir(directory).await else {
        return;
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        let expired = entry
            .metadata()
            .await
            .and_then(|metadata| metadata.modified())
            .ok()
            .and_then(|modified| modified.elapsed().ok())
            .is_some_and(|age| age > EXPORT_LINK_LIFETIME);
        if expired {
            let _ = tokio::fs::remove_file(entry.path()).await;
        }
    }
}

fn local_export(directory: &std::path::Path, name: &str) -> Result<std::path::PathBuf, ApiError> {
    let id = name
        .strip_suffix(".sqlite")
        .and_then(|id| uuid::Uuid::parse_str(id).ok())
        .ok_or_else(|| ApiError::bad_request("invalid export name"))?;
    Ok(directory.join(format!("{id}.sqlite")))
}

#[derive(Clone)]
struct DataApi {
    service: ControlPlaneService,
    hosts: reqwest::Client,
    exports: Option<Arc<Exports>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct QueryParams {
    actor_name: String,
    actor_id: String,
    sql: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ExportRequest {
    actor_name: String,
    actor_id: String,
}

async fn query(
    State(api): State<DataApi>,
    path: Path<ProjectPath>,
    params: Result<Query<QueryParams>, QueryRejection>,
) -> Result<Response, ApiError> {
    let Query(params) = params.map_err(ApiError::bad_request)?;
    let actor = api.actor(path, params.actor_name, params.actor_id).await?;
    tracing::info!(event = "actor_data_query", project_id = %actor.project_id, actor_name = %actor.actor_name, actor_id = %actor.actor_id, sql = %params.sql);
    let rows: Value = api
        .forward(&actor, "query", json!({"sql": params.sql}))
        .await?;
    Ok(no_store(rows))
}

async fn export(
    State(api): State<DataApi>,
    path: Path<ProjectPath>,
    body: Result<Json<ExportRequest>, JsonRejection>,
) -> Result<Response, ApiError> {
    let Json(request) = body.map_err(ApiError::json)?;
    let actor = api
        .actor(path, request.actor_name, request.actor_id)
        .await?;
    let exports = api
        .exports
        .as_ref()
        .ok_or_else(|| ApiError::unavailable("exports need Cloud Storage"))?;
    tracing::info!(event = "actor_data_export", project_id = %actor.project_id, actor_name = %actor.actor_name, actor_id = %actor.actor_id);
    let (upload, download) = exports.links(&actor).await.map_err(ApiError::internal)?;
    let reply: Value = api
        .forward(&actor, "export", json!({ "uploadUrl": upload }))
        .await?;
    Ok(no_store(json!({
        "url": download,
        "bytes": reply["bytes"],
        "expiresInSeconds": EXPORT_LINK_LIFETIME.as_secs(),
    })))
}

impl DataApi {
    async fn actor(
        &self,
        path: Path<ProjectPath>,
        actor_name: String,
        actor_id: String,
    ) -> Result<ActorKey, ApiError> {
        let actor = ActorKey {
            project_id: project_id(path)?,
            actor_name,
            actor_id,
        };
        actor.validate().map_err(ApiError::bad_request)?;
        self.service
            .ensure_project_access(&actor.project_id)
            .await
            .map_err(ApiError::access)?;
        Ok(actor)
    }

    /// Wakes the actor when it sleeps and sends `body` to its host, rerouting once when the
    /// cached host is gone.
    async fn forward<T: DeserializeOwned>(
        &self,
        actor: &ActorKey,
        operation: &str,
        mut body: Value,
    ) -> Result<T, ApiError> {
        let mut rerouted = false;
        loop {
            let target = self
                .service
                .resolve_actor_route(actor, None, None, None, None)
                .await
                .map_err(ApiError::routing)?;
            body["ownerEpoch"] = target.owner_epoch.into();
            let url = format!(
                "{}/v1/projects/{}/actors/{}/{}/data/{operation}",
                target.route.trim_end_matches('/'),
                actor.project_id,
                actor.actor_name,
                actor.actor_id
            );
            let sent = self
                .hosts
                .post(url)
                .bearer_auth(&target.token)
                .json(&body)
                .timeout(HOST_TIMEOUT)
                .send()
                .await;
            match sent {
                Err(error) if error.is_connect() && !rerouted => {
                    self.service.routes.remove(actor, &target.identity).await;
                    rerouted = true;
                }
                Err(_) => return Err(ApiError::unavailable("actor host did not answer")),
                Ok(response) => return host_reply(response).await,
            }
        }
    }
}

async fn host_reply<T: DeserializeOwned>(response: reqwest::Response) -> Result<T, ApiError> {
    let status = response.status();
    let body: Value = response
        .json()
        .await
        .map_err(|_| ApiError::unavailable("actor host answered without JSON"))?;
    if status.is_success() {
        return serde_json::from_value(body).map_err(ApiError::internal);
    }
    let message = body["error"]["message"]
        .as_str()
        .unwrap_or("actor host refused the request")
        .to_owned();
    Err(match status {
        StatusCode::BAD_REQUEST => ApiError::bad_request(message),
        _ => ApiError::unavailable(message),
    })
}

fn no_store(body: Value) -> Response {
    ([(header::CACHE_CONTROL, "no-store")], Json(body)).into_response()
}

fn file_name(actor: &ActorKey) -> String {
    format!("{}-{}.sqlite", actor.actor_name, actor.actor_id)
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || "-_.".contains(c) {
                c
            } else {
                '_'
            }
        })
        .collect()
}

#[cfg(test)]
#[path = "../../tests/unit/control_plane/data.rs"]
mod tests;
