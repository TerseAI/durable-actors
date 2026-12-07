use std::{collections::HashMap, sync::Arc};

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use subtle::ConstantTimeEq;
use tokio::sync::{Mutex, oneshot};

use super::process::HostReadiness;
use crate::sandbox::assignment::{AssignmentRequest, InitialOperation, InitialRequest};

pub(super) struct Assignment {
    pub environment: HashMap<String, String>,
    pub operation: Option<InitialOperation>,
    pub ready: oneshot::Sender<Readiness>,
}

pub(super) struct NotStarted;

pub(super) type Readiness = Result<HostReadiness, NotStarted>;

pub(super) fn decline(readiness: Option<oneshot::Sender<Readiness>>) {
    if let Some(readiness) = readiness {
        let _ = readiness.send(Err(NotStarted));
    }
}

#[derive(serde::Deserialize)]
#[serde(untagged)]
enum AssignmentInput {
    Operation(AssignmentRequest),
    Environment(HashMap<String, String>),
}

/// Where a suspended host waits for the assignment that resumes it.
pub(super) type ResumeSlot = Arc<Mutex<Option<oneshot::Sender<Assignment>>>>;

struct AssignmentState {
    authorization: String,
    pending: Mutex<Option<oneshot::Sender<Assignment>>>,
    resume: ResumeSlot,
    evict: Arc<tokio::sync::Notify>,
}

pub(super) fn router(
    token: String,
    pending: oneshot::Sender<Assignment>,
    resume: ResumeSlot,
    evict: Arc<tokio::sync::Notify>,
) -> Router {
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/assign", post(assign))
        .route("/resume", post(resume_host))
        .route("/idle", post(go_idle))
        .layer(DefaultBodyLimit::disable())
        .with_state(Arc::new(AssignmentState {
            authorization: format!("Bearer {token}"),
            pending: Mutex::new(Some(pending)),
            resume,
            evict,
        }))
}

async fn assign(
    State(state): State<Arc<AssignmentState>>,
    headers: HeaderMap,
    Json(input): Json<AssignmentInput>,
) -> Result<Json<HostReadiness>, StatusCode> {
    let (environment, operation) = accepted(&state, &headers, input)?;
    let pending = state.pending.lock().await.take();
    deliver(pending, environment, operation).await
}

async fn resume_host(
    State(state): State<Arc<AssignmentState>>,
    headers: HeaderMap,
    Json(input): Json<AssignmentInput>,
) -> Result<Json<HostReadiness>, StatusCode> {
    let (environment, operation) = accepted(&state, &headers, input)?;
    let pending = state.resume.lock().await.take();
    deliver(pending, environment, operation).await
}

/// The VM's agent needs room: an idle host suspends now. Only a host waiting at that moment hears
/// it, so a request that arrives while the host is busy or suspended is dropped.
async fn go_idle(State(state): State<Arc<AssignmentState>>, headers: HeaderMap) -> StatusCode {
    match authorized(&state, &headers) {
        Ok(()) => {
            state.evict.notify_waiters();
            StatusCode::ACCEPTED
        }
        Err(status) => status,
    }
}

fn authorized(state: &AssignmentState, headers: &HeaderMap) -> Result<(), StatusCode> {
    let supplied = headers
        .get("authorization")
        .ok_or(StatusCode::UNAUTHORIZED)?;
    match bool::from(state.authorization.as_bytes().ct_eq(supplied.as_bytes())) {
        true => Ok(()),
        false => Err(StatusCode::UNAUTHORIZED),
    }
}

fn accepted(
    state: &AssignmentState,
    headers: &HeaderMap,
    input: AssignmentInput,
) -> Result<(HashMap<String, String>, Option<InitialOperation>), StatusCode> {
    authorized(state, headers)?;
    let (environment, operation) = match input {
        AssignmentInput::Operation(request) => (request.environment, Some(request.operation)),
        AssignmentInput::Environment(environment) => (environment, None),
    };
    if let Some(operation) = &operation {
        validate_operation(&environment, operation).map_err(|_| StatusCode::BAD_REQUEST)?;
    }
    Ok((environment, operation))
}

async fn deliver(
    pending: Option<oneshot::Sender<Assignment>>,
    environment: HashMap<String, String>,
    operation: Option<InitialOperation>,
) -> Result<Json<HostReadiness>, StatusCode> {
    let pending = pending.ok_or(StatusCode::CONFLICT)?;
    let received = std::time::Instant::now();
    let (ready, receive) = oneshot::channel();
    pending
        .send(Assignment {
            environment,
            operation,
            ready,
        })
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    match receive.await {
        Ok(Ok(ready)) => {
            tracing::info!(
                event = "host_assignment_replied",
                host_id = %ready.host_id,
                duration_ms = received.elapsed().as_secs_f64() * 1000.0
            );
            Ok(Json(ready))
        }
        Ok(Err(NotStarted)) => Err(StatusCode::CONFLICT),
        Err(_) => Err(StatusCode::SERVICE_UNAVAILABLE),
    }
}

fn validate_operation(
    environment: &HashMap<String, String>,
    operation: &InitialOperation,
) -> anyhow::Result<()> {
    use anyhow::{Context, ensure};
    let actor: crate::actor::ActorKey = serde_json::from_str(
        environment
            .get("DURABLE_ACTORS_ACTOR")
            .context("actor identity missing")?,
    )?;
    let requested = match &operation.request {
        InitialRequest::Invoke { invocation, .. } => {
            invocation.validate()?;
            &invocation.actor
        }
        InitialRequest::Socket { invocation } => {
            invocation.actor.validate()?;
            &invocation.actor
        }
    };
    ensure!(requested == &actor, "assignment operation actor mismatch");
    ensure!(
        operation.routing_ms.is_finite() && operation.routing_ms >= 0.0,
        "invalid routing time"
    );
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/unit/host/assignment.rs"]
mod tests;
