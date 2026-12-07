//! The node agent: one per Firecracker node, it runs every VM on the node for the control plane.
//! VM `n` lives in network namespace `fc<n>`, reached on the agent's pod IP at ports `20000 + 2n`
//! (host) and `20001 + 2n` (assignment).

use std::{future::Future, sync::Arc};

use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};

use super::api::{CreateVm, Inventory, RESUMED_HEADER};
use crate::sandbox::SpareHandle;

mod config;
mod disks;
mod jail;
mod logs;
mod memory;
mod parked;
mod telemetry;
mod templates;
mod vms;

use config::AgentConfig;
use vms::{CreateError, Vms};

pub async fn serve(shutdown: impl Future<Output = ()> + Send + 'static) -> Result<()> {
    let config = Arc::new(AgentConfig::from_env()?);
    prepare_node(&config).await?;
    let telemetry = telemetry::Telemetry::connect(config.telemetry.as_ref(), &config.node).await?;
    let vms = Vms::new(config.clone(), telemetry);
    vms.prepare().await?;
    tokio::spawn(vms.clone().maintain());
    tokio::spawn(vms.clone().keep_vmms_warm());
    let listener = tokio::net::TcpListener::bind(&config.bind).await?;
    tracing::info!(bind = %config.bind, node = %config.node, "Firecracker agent is ready");
    let routes = Router::new()
        .route("/inventory", get(inventory))
        .route("/vms", post(create))
        .route("/vms/{name}", delete(retire))
        .route("/drain", post(drain).delete(undrain))
        .layer(middleware::from_fn_with_state(config.clone(), authorize))
        .route(
            "/vms/{name}/resume",
            post(forward_resume).layer(DefaultBodyLimit::disable()),
        )
        .with_state(vms);
    axum::serve(listener, routes)
        .with_graceful_shutdown(shutdown)
        .await?;
    Ok(())
}

/// Readies the node for VMs: KVM, a network namespace per VM slot, the VMs' parent cgroup, and
/// copies of the images on the local SSD. VMs of an earlier agent outlive it in their cgroups, so
/// they are killed and their jails go.
async fn prepare_node(config: &AgentConfig) -> Result<()> {
    ensure!(
        tokio::fs::try_exists("/dev/kvm").await?,
        "/dev/kvm is missing: the node needs nested virtualization or bare metal"
    );
    let status = tokio::process::Command::new(&config.images.netns_script)
        .arg(config.slots.to_string())
        .status()
        .await?;
    ensure!(status.success(), "network namespace setup failed");
    jail::enable_cgroups(config.numa_pin).await?;
    jail::kill_vms().await?;
    for stale in [config.jails(), config.stock(), config.templates()] {
        if tokio::fs::try_exists(&stale).await? {
            tokio::fs::remove_dir_all(&stale).await?;
        }
    }
    let local = config.local_images();
    tokio::fs::create_dir_all(&local).await?;
    for (from, name) in [
        (&config.images.kernel, "vmlinux"),
        (&config.images.rootfs, "rootfs.ext4"),
        (&config.images.slot, "slot.ext4"),
    ] {
        let to = local.join(name);
        let copied = tokio::process::Command::new("cp")
            .arg("--sparse=always")
            .arg(from)
            .arg(&to)
            .status()
            .await?;
        ensure!(copied.success(), "copy {} failed", from.display());
        tokio::fs::set_permissions(&to, std::os::unix::fs::PermissionsExt::from_mode(0o444))
            .await
            .with_context(|| format!("make {} read-only", to.display()))?;
    }
    Ok(())
}

async fn authorize(
    State(config): State<Arc<AgentConfig>>,
    request: Request,
    next: Next,
) -> Response {
    let expected = format!("Bearer {}", config.token);
    let given = request
        .headers()
        .get("authorization")
        .map(|value| value.as_bytes());
    if given.is_some_and(|given| {
        aws_lc_rs::constant_time::verify_slices_are_equal(given, expected.as_bytes()).is_ok()
    }) {
        next.run(request).await
    } else {
        StatusCode::UNAUTHORIZED.into_response()
    }
}

async fn inventory(State(vms): State<Arc<Vms>>) -> Json<Inventory> {
    Json(vms.inventory())
}

async fn create(
    State(vms): State<Arc<Vms>>,
    Json(request): Json<CreateVm>,
) -> Result<(HeaderMap, Json<SpareHandle>), (StatusCode, String)> {
    valid_name(&request.name).map_err(|error| (StatusCode::BAD_REQUEST, error.to_string()))?;
    match vms.create(request).await {
        Ok(started) => {
            let mut headers = HeaderMap::new();
            if started.resumed {
                headers.insert(RESUMED_HEADER, HeaderValue::from_static("true"));
            }
            Ok((headers, Json(started.handle)))
        }
        Err(error) => {
            let status = match &error {
                CreateError::Exists => StatusCode::CONFLICT,
                CreateError::Unavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
                CreateError::Failed(_) => StatusCode::INTERNAL_SERVER_ERROR,
            };
            if let CreateError::Failed(_) = &error {
                tracing::warn!(error = %error, "Firecracker VM did not start");
            }
            Err((status, error.to_string()))
        }
    }
}

async fn retire(State(vms): State<Arc<Vms>>, Path(name): Path<String>) -> StatusCode {
    if vms.retire(&name).await {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    }
}

/// A control plane's resume of a restored VM. The VM's host checks the token it carries.
async fn forward_resume(
    State(vms): State<Arc<Vms>>,
    Path(name): Path<String>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let authorization = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    match vms.forward_resume(&name, authorization, body).await {
        Ok((status, body)) => (
            StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            body,
        )
            .into_response(),
        Err(error) => (StatusCode::BAD_GATEWAY, format!("{error:#}")).into_response(),
    }
}

async fn drain(State(vms): State<Arc<Vms>>) -> StatusCode {
    vms.drain(true);
    StatusCode::NO_CONTENT
}

async fn undrain(State(vms): State<Arc<Vms>>) -> StatusCode {
    vms.drain(false);
    StatusCode::NO_CONTENT
}

/// VM names become jail directories and cgroups, so they stay plain.
fn valid_name(name: &str) -> Result<()> {
    ensure!(
        !name.is_empty()
            && name.len() <= 63
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-'),
        "invalid VM name"
    );
    Ok(())
}
