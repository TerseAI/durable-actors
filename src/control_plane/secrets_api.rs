use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{Path, State, rejection::JsonRejection},
    http::StatusCode,
    routing::put,
};

use super::{
    admin::AdminService,
    public_api::{ApiError, ProjectPath, admin_only, project_id},
};
use crate::sandbox::secrets::{CustomerSecrets, SecretWriter};

/// The routes that write a project's secrets where the control plane keeps them itself.
pub(super) fn router(admin: AdminService, secrets: Arc<dyn SecretWriter>) -> Router {
    let routes = Router::new()
        .route(
            "/v1/projects/{project_id}/secrets",
            put(put_secrets).delete(delete_secrets),
        )
        .with_state(secrets);
    admin_only(routes, admin)
}

async fn put_secrets(
    State(secrets): State<Arc<dyn SecretWriter>>,
    path: Path<ProjectPath>,
    request: Result<Json<CustomerSecrets>, JsonRejection>,
) -> Result<StatusCode, ApiError> {
    let project = project_id(path)?;
    let Json(values) = request.map_err(unreadable)?;
    let values = values.accepted().map_err(ApiError::bad_request)?;
    secrets
        .put(&project, &values)
        .await
        .map_err(ApiError::internal)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn delete_secrets(
    State(secrets): State<Arc<dyn SecretWriter>>,
    path: Path<ProjectPath>,
) -> Result<StatusCode, ApiError> {
    let project = project_id(path)?;
    secrets.delete(&project).await.map_err(ApiError::internal)?;
    Ok(StatusCode::NO_CONTENT)
}

/// The parser's own message can quote the body it rejects, so it is not passed on.
fn unreadable(error: JsonRejection) -> ApiError {
    if error.status() == StatusCode::PAYLOAD_TOO_LARGE {
        ApiError::json(error)
    } else {
        ApiError::bad_request("secrets must be a JSON object of strings")
    }
}

#[cfg(test)]
#[path = "../../tests/unit/control_plane/secrets_api.rs"]
mod tests;
