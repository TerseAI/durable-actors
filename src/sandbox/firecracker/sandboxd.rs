use std::{future::Future, sync::Arc};

use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Path, Request, State},
    http::StatusCode,
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};

use super::{
    api::{BuildSnapshot, CreateVm, Inventory, PrepareSizes, WantedSnapshot},
    caller_identity::{Cached, Verifier, kubernetes::TokenReviews},
};
use crate::sandbox::SpareHandle;

mod bases;
mod code_disk;
mod config;
mod deployment_snapshots;
mod disks;
mod jail;
mod logs;
mod page_faults;
mod parked;
mod size_snapshots;
mod snapshot_store;
mod telemetry;
mod vms;

use config::SandboxdConfig;
use vms::{CreateError, Retired, Vms};

pub async fn serve(shutdown: impl Future<Output = ()> + Send + 'static) -> Result<()> {
    let config = Arc::new(SandboxdConfig::from_env()?);
    let verifier: Arc<dyn Verifier> = Arc::new(Cached::new(TokenReviews::new(
        kube::Client::try_default().await?,
        config.control_plane_account.clone(),
    )));
    prepare_node(&config).await?;
    let telemetry = telemetry::Telemetry::connect(config.telemetry.as_ref(), &config.node).await?;
    let bases =
        bases::ParkedBases::connect(config.base_bucket.as_deref(), config.base_staging()).await?;
    let vms = Vms::new(
        config.clone(),
        telemetry,
        bases,
        snapshot_store(&config).await?,
    );
    vms.prepare().await?;
    tokio::spawn(vms.clone().maintain());
    tokio::spawn(vms.clone().keep_vmms_warm());
    let listener = tokio::net::TcpListener::bind(&config.bind).await?;
    tracing::info!(bind = %config.bind, node = %config.node, "sandboxd is ready");
    let routes = Router::new()
        .route("/inventory", get(inventory))
        .route("/vms", post(create))
        .route("/vms/{name}", delete(retire))
        .route("/drain", post(drain))
        .route("/size_snapshots", post(prepare_sizes))
        .route("/deployment_snapshots", post(build_snapshot))
        .route("/deployment_snapshots/reconcile", post(reconcile_snapshots))
        .layer(middleware::from_fn_with_state(verifier, authorize))
        .with_state(vms.clone());
    axum::serve(listener, routes)
        .with_graceful_shutdown(drained(vms, shutdown))
        .await?;
    Ok(())
}

async fn drained(vms: Arc<Vms>, shutdown: impl Future<Output = ()>) {
    shutdown.await;
    vms.stop().await;
}

/// VMs of an earlier sandboxd outlive it in their cgroups, so they are killed and their jails go.
async fn prepare_node(config: &SandboxdConfig) -> Result<()> {
    ensure!(
        tokio::fs::try_exists("/dev/kvm").await?,
        "/dev/kvm is missing: the node needs nested virtualization or bare metal"
    );
    jail::enable_cgroups().await?;
    // Guests of the earlier sandboxd stop before netns.sh briefly lifts their egress rules.
    jail::kill_vms().await?;
    let status = tokio::process::Command::new(&config.images.netns_script)
        .arg(config.cells.to_string())
        .status()
        .await?;
    ensure!(status.success(), "network namespace setup failed");
    for stale in [
        config.jails(),
        config.blank_disks(),
        config.base_staging(),
        config.size_snapshots(),
    ] {
        if tokio::fs::try_exists(&stale).await? {
            tokio::fs::remove_dir_all(&stale).await?;
        }
    }
    copy_images(config).await
}

async fn snapshot_store(
    config: &Arc<SandboxdConfig>,
) -> Result<Option<snapshot_store::SnapshotStore>> {
    let Some(bucket) = &config.snapshot_bucket else {
        return Ok(None);
    };
    let digested = config.clone();
    let runtime =
        tokio::task::spawn_blocking(move || snapshot_store::runtime_digest(&digested)).await??;
    tracing::info!(runtime = %runtime, "deployment snapshots shared through {bucket}");
    Ok(Some(
        snapshot_store::SnapshotStore::connect(bucket, runtime).await?,
    ))
}

async fn copy_images(config: &SandboxdConfig) -> Result<()> {
    let local = config.local_images();
    tokio::fs::create_dir_all(&local).await?;
    for (from, name) in [
        (&config.images.kernel, "vmlinux"),
        (&config.images.rootfs, "rootfs.ext4"),
    ] {
        let to = local.join(name);
        let copied = tokio::process::Command::new("cp")
            .arg("--sparse=always")
            .arg(from)
            .arg(&to)
            .status()
            .await?;
        ensure!(copied.success(), "copy {} failed", from.display());
    }
    disks::format_images(&local).await?;
    for name in [
        "vmlinux",
        "rootfs.ext4",
        disks::SLOT_IMAGE,
        disks::SCRATCH_IMAGE,
    ] {
        let image = local.join(name);
        tokio::fs::set_permissions(&image, std::os::unix::fs::PermissionsExt::from_mode(0o444))
            .await
            .with_context(|| format!("make {} read-only", image.display()))?;
    }
    Ok(())
}

/// 500, not 503: the control plane would take 503 to mean the node is full.
async fn authorize(
    State(verifier): State<Arc<dyn Verifier>>,
    request: Request,
    next: Next,
) -> Response {
    let token = request
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    let Some(token) = token else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    match verifier.allows(token).await {
        Ok(true) => next.run(request).await,
        Ok(false) => StatusCode::UNAUTHORIZED.into_response(),
        Err(error) => {
            tracing::warn!(error = %format!("{error:#}"), "control plane token not reviewed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

async fn inventory(State(vms): State<Arc<Vms>>) -> Json<Inventory> {
    Json(vms.inventory())
}

async fn create(
    State(vms): State<Arc<Vms>>,
    Json(request): Json<CreateVm>,
) -> Result<Json<SpareHandle>, (StatusCode, String)> {
    valid_name(&request.name).map_err(|error| (StatusCode::BAD_REQUEST, error.to_string()))?;
    // A caller that gives up must not cancel a start halfway: its cell and memory would be lost.
    let created = tokio::spawn(async move { vms.create(request).await }).await;
    match created.unwrap_or_else(|error| Err(CreateError::Failed(error.into()))) {
        Ok(spare) => Ok(Json(spare)),
        Err(error) => {
            let status = match &error {
                CreateError::Exists => StatusCode::CONFLICT,
                CreateError::Unavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
                CreateError::Failed(_) => StatusCode::INTERNAL_SERVER_ERROR,
            };
            if let CreateError::Failed(_) = &error {
                tracing::warn!(event = "firecracker_vm_start_failed", error = %error,
                    "Firecracker VM did not start");
            }
            Err((status, error.to_string()))
        }
    }
}

async fn retire(State(vms): State<Arc<Vms>>, Path(name): Path<String>) -> StatusCode {
    match vms.retire(&name).await {
        Retired::Stopped => StatusCode::NO_CONTENT,
        Retired::Running => StatusCode::GATEWAY_TIMEOUT,
        Retired::Unknown => StatusCode::NOT_FOUND,
    }
}

async fn drain(State(vms): State<Arc<Vms>>) -> StatusCode {
    vms.start_drain();
    StatusCode::ACCEPTED
}

async fn prepare_sizes(
    State(vms): State<Arc<Vms>>,
    Json(request): Json<PrepareSizes>,
) -> StatusCode {
    vms.prepare_sizes(request.resources);
    StatusCode::ACCEPTED
}

async fn build_snapshot(
    State(vms): State<Arc<Vms>>,
    Json(request): Json<BuildSnapshot>,
) -> StatusCode {
    vms.build_deployment_snapshot(request);
    StatusCode::ACCEPTED
}

async fn reconcile_snapshots(
    State(vms): State<Arc<Vms>>,
    Json(wanted): Json<Vec<WantedSnapshot>>,
) -> Result<Json<Vec<usize>>, (StatusCode, String)> {
    vms.reconcile(wanted)
        .await
        .map(Json)
        .map_err(|error| (StatusCode::INTERNAL_SERVER_ERROR, format!("{error:#}")))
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
