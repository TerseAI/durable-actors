use std::{future::Future, sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Path, Request, State},
    http::StatusCode,
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};

use super::api::{CreateVm, Drain, Inventory};
use crate::sandbox::SpareHandle;

mod code_disk;
mod config;
mod deployment_snapshots;
mod disks;
mod jail;
mod logs;
mod page_faults;
mod parked;
mod size_snapshots;
mod telemetry;
mod vms;

use config::SandboxdConfig;
use vms::{CreateError, Retired, Vms};

pub async fn serve(shutdown: impl Future<Output = ()> + Send + 'static) -> Result<()> {
    let config = Arc::new(SandboxdConfig::from_env()?);
    prepare_node(&config).await?;
    let telemetry = telemetry::Telemetry::connect(config.telemetry.as_ref(), &config.node).await?;
    let vms = Vms::new(config.clone(), telemetry);
    vms.prepare().await?;
    tokio::spawn(vms.clone().maintain());
    tokio::spawn(vms.clone().keep_vmms_warm());
    let listener = tokio::net::TcpListener::bind(&config.bind).await?;
    tracing::info!(bind = %config.bind, node = %config.node, "sandboxd is ready");
    let routes = Router::new()
        .route("/inventory", get(inventory))
        .route("/vms", post(create))
        .route("/vms/{name}", delete(retire))
        .route("/drain", post(drain).delete(undrain))
        .layer(middleware::from_fn_with_state(config.clone(), authorize))
        .with_state(vms.clone());
    axum::serve(listener, routes)
        .with_graceful_shutdown(drained(vms, shutdown))
        .await?;
    Ok(())
}

/// A rolling update drains each node: the sandboxd serves until its VMs are gone.
async fn drained(vms: Arc<Vms>, shutdown: impl Future<Output = ()>) {
    shutdown.await;
    vms.drain(None).await;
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
        config.size_snapshots(),
    ] {
        if tokio::fs::try_exists(&stale).await? {
            tokio::fs::remove_dir_all(&stale).await?;
        }
    }
    copy_images(config).await
}

async fn copy_images(config: &SandboxdConfig) -> Result<()> {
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
    State(config): State<Arc<SandboxdConfig>>,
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

async fn drain(State(vms): State<Arc<Vms>>, request: Option<Json<Drain>>) -> StatusCode {
    let deadline = request.and_then(|Json(drain)| drain.deadline_seconds);
    vms.start_drain(deadline.map(Duration::from_secs));
    StatusCode::ACCEPTED
}

async fn undrain(State(vms): State<Arc<Vms>>) -> StatusCode {
    vms.undrain();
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
