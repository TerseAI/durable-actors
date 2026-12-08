//! The node agent: one per Firecracker node, it runs every VM on the node for the control plane,
//! which reaches it over TLS.
//! VM `n` lives in network namespace `fc<n>`, reached on the agent's pod IP at ports `20000 + 2n`
//! (host) and `20001 + 2n` (assignment).

use std::{future::Future, path::PathBuf, sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    middleware,
    routing::{delete, get, post},
};

use super::{
    api::{CreateVm, Drain, Inventory, PrepareTemplates},
    identity::{IDENTITY_PATH, IdentityProof},
};
use crate::{
    control_plane::{
        agent_ticket::AgentTicketVerifier,
        published_keys::{ControlPlaneKeySet, PublishedKeys},
    },
    sandbox::SpareHandle,
};

mod code_disk;
mod code_snapshots;
mod config;
mod disks;
mod jail;
mod logs;
mod memory;
mod node_capacity;
mod page_faults;
mod parked;
mod telemetry;
mod templates;
mod tickets;
mod tls;
mod vms;

use config::AgentConfig;
use tickets::{TicketKeys, Tickets};
use tls::{Peer, ServerIdentity};
use vms::{CreateError, Retired, Vms};

pub async fn serve(shutdown: impl Future<Output = ()> + Send + 'static) -> Result<()> {
    let config = Arc::new(AgentConfig::from_env()?);
    let identity = ServerIdentity::generate(&config.node)?;
    let tickets = Arc::new(Tickets::new(
        ticket_keys(&config),
        config.node.clone(),
        identity.certificate.clone(),
    ));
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
        .route("/templates", post(prepare_templates))
        .route("/drain", post(drain).delete(undrain))
        .with_state(vms.clone())
        .merge(identity_routes(config.identity_token_file.clone()))
        .layer(middleware::from_fn_with_state(tickets, tickets::authorize))
        .into_make_service_with_connect_info::<Peer>();
    axum::serve(identity.listen(listener)?, routes)
        .with_graceful_shutdown(drained(vms, shutdown))
        .await?;
    Ok(())
}

/// The control plane's keys, fetched in the background: the agent serves without them and
/// answers 503 until it has them.
fn ticket_keys(config: &AgentConfig) -> Arc<TicketKeys> {
    let (issuer, audience) = (
        config.tickets.issuer.clone(),
        config.tickets.audience.clone(),
    );
    PublishedKeys::load(
        Arc::new(ControlPlaneKeySet::of(&config.guest.control_plane_url)),
        move |keys| AgentTicketVerifier::new(keys, &issuer, &audience),
    )
}

fn identity_routes(token_file: PathBuf) -> Router {
    Router::new()
        .route(IDENTITY_PATH, get(identity))
        .with_state(token_file)
}

/// The agent serves until it is told to stop and its VMs are gone, so a rolling update drains
/// each node.
async fn drained(vms: Arc<Vms>, shutdown: impl Future<Output = ()>) {
    shutdown.await;
    vms.drain(None).await;
}

/// Readies the node for VMs: KVM, a network namespace per VM slot, the VMs' parent cgroup, and
/// copies of the images on the local SSD beside the empty scratch image. VMs of an earlier agent
/// outlive it in their cgroups, so they are killed, and their jails go with their scratch disks.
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
        read_only(&to).await?;
    }
    if config.scratch_mib > 0 {
        let scratch = local.join(disks::SCRATCH_IMAGE);
        disks::format_scratch(&scratch, config.scratch_mib).await?;
        read_only(&scratch).await?;
    }
    Ok(())
}

async fn read_only(image: &std::path::Path) -> Result<()> {
    tokio::fs::set_permissions(image, std::os::unix::fs::PermissionsExt::from_mode(0o444))
        .await
        .with_context(|| format!("make {} read-only", image.display()))
}

/// The service-account token of the agent's pod, which the kubelet keeps fresh. The ticket that
/// admitted the request names the agent's certificate, so the token reaches only a control plane
/// that sees that certificate.
async fn identity(State(token_file): State<PathBuf>) -> Result<Json<IdentityProof>, StatusCode> {
    match tokio::fs::read_to_string(&token_file).await {
        Ok(token) => Ok(Json(IdentityProof {
            token: token.trim().to_owned(),
        })),
        Err(error) => {
            tracing::warn!(event = "firecracker_agent_identity_unreadable", %error,
                "the agent's service-account token could not be read");
            Err(StatusCode::SERVICE_UNAVAILABLE)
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
    match vms.create(request).await {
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

async fn prepare_templates(
    State(vms): State<Arc<Vms>>,
    Json(request): Json<PrepareTemplates>,
) -> StatusCode {
    vms.prepare_templates(request.resources);
    StatusCode::ACCEPTED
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
