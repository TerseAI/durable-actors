use std::{
    future::Future,
    path::Path,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use tokio::net::TcpListener;

use super::config::{ActorHostConfig, executor_runtime};
use super::process::{HostStartupTimings, serve_assigned_host, spawn_executor_process};
use crate::actor::{ActorExecutorListener, WarmExecutor};
use crate::bucket::WarmStorage;
use crate::litestream::{Litestream, Replicator};

pub(super) struct WarmHost {
    pub operation: Option<crate::sandbox::assignment::InitialOperation>,
    pub readiness: Option<tokio::sync::oneshot::Sender<super::assignment::Readiness>>,
    pub listener: TcpListener,
    pub executor: WarmExecutor,
    pub javascript: tokio::process::Child,
    pub storage: WarmStorage,
    pub control_plane: Option<WarmControlPlane>,
    pub node_cache: Option<crate::node_cache::NodeCacheConnection>,
    pub replication: Arc<dyn Replicator>,
    pub suspension: Option<super::process::Suspension>,
}

pub(super) struct WarmControlPlane {
    pub url: String,
    pub client: crate::control_plane::ControlPlaneClient,
}

pub async fn serve_spare(shutdown: impl Future<Output = ()> + Send + 'static) -> Result<()> {
    super::protect_runtime_credentials()?;
    let replication = Arc::new(Litestream::default());
    let socket = std::env::var("DURABLE_ACTORS_EXECUTOR_SOCKET")
        .unwrap_or_else(|_| "/tmp/durable-actors-executor.sock".into());
    let control_bind =
        std::env::var("DURABLE_ACTORS_SPARE_BIND").unwrap_or_else(|_| "0.0.0.0:7102".into());
    let control = TcpListener::bind(&control_bind).await?;
    let ready = std::env::var("DURABLE_ACTORS_SPARE_READY_FILE")
        .unwrap_or_else(|_| "/tmp/durable-actors-spare-ready".into());
    let bind = std::env::var("DURABLE_ACTORS_HOST_BIND").unwrap_or_else(|_| "0.0.0.0:7101".into());
    let listener = TcpListener::bind(bind).await?;
    let mut ipc = ActorExecutorListener::bind(&socket).await?;
    let configured_runtime = std::env::var("DURABLE_ACTORS_EXECUTOR_RUNTIME").ok();
    let runtime = executor_runtime(None, configured_runtime.as_deref())?;
    let mut javascript = spawn_executor_process(true, &mut ipc, runtime)?;
    let resumes = std::env::var_os("DURABLE_ACTORS_SPARE_RESUME_FILE");
    let (executor, storage, control_plane, node_cache, guest_keys, token) = match resumes {
        Some(resume) => warm_across_snapshot(ipc, &ready, resume.into()).await?,
        None => warm(ipc).await?,
    };
    ensure!(token.len() >= 32, "spare token is too short");
    let (send, receive) = tokio::sync::oneshot::channel();
    let resume = super::assignment::ResumeSlot::default();
    let evict = Arc::new(tokio::sync::Notify::new());
    let suspension = std::env::var("DURABLE_ACTORS_SUSPEND_ON_IDLE")
        .is_ok_and(|value| value == "1")
        .then(|| super::process::Suspension {
            resume: resume.clone(),
            ready_file: ready.clone().into(),
            runtime,
            reconnect: Arc::default(),
            reconnected: Arc::default(),
            evict: evict.clone(),
            guest_keys: guest_keys.clone(),
        });
    let stop = tokio_util::sync::CancellationToken::new();
    let stop_guard = stop.clone().drop_guard();
    let router = super::assignment::router(token, send, resume, evict);
    let cycle = suspension
        .as_ref()
        .map(|suspension| (suspension.reconnect.clone(), suspension.reconnected.clone()));
    let mut server = tokio::spawn(serve_control(control, control_bind, router, stop, cycle));
    tokio::fs::write(&ready, b"ready\n").await?;
    tokio::pin!(shutdown);
    let assigned = tokio::select! {
        value = receive => value?,
        result = &mut server => anyhow::bail!("spare assignment server stopped: {result:?}"),
        status = javascript.wait() => anyhow::bail!("generic actor executor exited: {}", status?),
        () = &mut shutdown => return Ok(()),
        () = storage.keep_warm() => unreachable!("storage warmup stopped"),
        () = async {
            match &node_cache {
                Some(cache) => cache.keep_warm().await,
                None => std::future::pending().await,
            }
        } => unreachable!("node cache warmup stopped"),
    };
    tokio::fs::remove_file(&ready).await?;
    let timings = HostStartupTimings::start();
    let configured = assigned_config(&assigned.environment, runtime).and_then(|config| {
        if let Some(keys) = &guest_keys {
            keys.set(&config.invocation_auth.public_keys)?;
        }
        Ok(config)
    });
    let result = match configured {
        Ok(config) => {
            let warm = WarmHost {
                operation: assigned.operation,
                readiness: Some(assigned.ready),
                listener,
                executor,
                javascript,
                storage,
                control_plane,
                node_cache,
                replication,
                suspension,
            };
            let timings = timings.configuration_loaded();
            serve_assigned_host(config, timings, Some(warm), shutdown).await
        }
        Err(error) => {
            super::assignment::decline(Some(assigned.ready));
            Err(error)
        }
    };
    // Exiting before the assignment reply is written would turn a declined operation into a lost one.
    drop(stop_guard);
    let _ = tokio::time::timeout(Duration::from_secs(2), server).await;
    result
}

/// Serves the spare's control routes. Before its VM is snapshotted, a suspending host has the
/// server close every connection, so the control plane never reuses one that the snapshot froze.
async fn serve_control(
    mut listener: TcpListener,
    bind: String,
    router: axum::Router,
    stop: tokio_util::sync::CancellationToken,
    cycle: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
) -> std::io::Result<()> {
    loop {
        let requested = cycle.as_ref().map(|(reconnect, _)| reconnect.clone());
        let reconnect = async move {
            match requested {
                Some(reconnect) => reconnect.notified().await,
                None => std::future::pending().await,
            }
        };
        let stopping = stop.clone();
        axum::serve(crate::entrypoint::accept_options(listener), router.clone())
            .with_graceful_shutdown(async move {
                tokio::select! { () = stopping.cancelled() => {}, () = reconnect => {} }
            })
            .await?;
        if stop.is_cancelled() {
            return Ok(());
        }
        listener = TcpListener::bind(&bind).await?;
        if let Some((_, reconnected)) = &cycle {
            reconnected.notify_one();
        }
    }
}

type Warmed = (
    WarmExecutor,
    WarmStorage,
    Option<WarmControlPlane>,
    Option<crate::node_cache::NodeCacheConnection>,
    Option<crate::node_cache::GuestSlotKeys>,
    String,
);

async fn warm(ipc: ActorExecutorListener) -> Result<Warmed> {
    let (warmed, control_plane, node_cache) = tokio::join!(
        async {
            tokio::try_join!(
                async { tokio::time::timeout(Duration::from_secs(30), ipc.accept_warm()).await? },
                async {
                    let storage = WarmStorage::new().await?;
                    storage.preconnect().await;
                    anyhow::Ok(storage)
                },
            )
        },
        prewarm_control_plane(std::env::var("DURABLE_ACTORS_CONTROL_PLANE_URL").ok()),
        crate::node_cache::NodeCacheConnection::warm_from_env(),
    );
    let (executor, storage) = warmed?;
    let token = std::env::var("DURABLE_ACTORS_SPARE_TOKEN").context("spare token missing")?;
    Ok((
        executor,
        storage,
        Some(control_plane?),
        node_cache?,
        None,
        token,
    ))
}

/// A spare inside a VM template warms what survives a restore, writes `parked` to its ready file
/// and waits for the snapshot. Each VM restored from a template gets its own token in `resume`,
/// and only then opens connections, which a snapshot can't carry.
async fn warm_across_snapshot(
    ipc: ActorExecutorListener,
    ready: &str,
    resume: std::path::PathBuf,
) -> Result<Warmed> {
    let (executor, storage, ()) = tokio::try_join!(
        async { tokio::time::timeout(Duration::from_secs(30), ipc.accept_warm()).await? },
        WarmStorage::new(),
        super::actor_database::warm_sqlite("/tmp/warm.sqlite3".into()),
    )?;
    // Built before the snapshot: every restored VM would otherwise load the trust roots again.
    let node_cache = crate::node_cache::NodeCacheConnection::from_env()?;
    tokio::fs::write(ready, b"parked\n").await?;
    let token = wait_for_token(&resume).await?;
    // A resumed clone reports ready before its first storage connection, which takes longer.
    storage.preconnect_in_background();
    let resumed = std::time::Instant::now();
    let ms = |since: std::time::Instant| since.elapsed().as_secs_f64() * 1000.0;
    let (control_plane, cache) = tokio::join!(
        async {
            let control_plane =
                prewarm_control_plane(std::env::var("DURABLE_ACTORS_CONTROL_PLANE_URL").ok()).await;
            (control_plane, ms(resumed))
        },
        async {
            let code = async {
                if let Some(cache) = &node_cache {
                    cache.preconnect_code().await;
                }
            };
            let (slot, ()) = tokio::join!(serve_guest_slot(), code);
            let (keys, mount_ms) = slot?;
            let slot_ms = ms(resumed);
            if let Some(cache) = &node_cache {
                cache.preconnect().await;
            }
            anyhow::Ok((keys, mount_ms, slot_ms, ms(resumed)))
        },
    );
    let (control_plane, control_plane_ms) = control_plane;
    let (keys, mount_ms, slot_ms, cache_ms) = cache?;
    tracing::info!(
        event = "spare_resumed",
        control_plane_ms,
        mount_ms,
        slot_ms,
        cache_ms,
        duration_ms = ms(resumed)
    );
    Ok((executor, storage, Some(control_plane?), node_cache, keys, token))
}

/// A host in its own VM keeps its database on the VM's slot disk, beside the node cache that serves
/// it to the host. Init mounts the disk while the host connects; returns once the cache serves, with
/// how long the mount took to appear.
async fn serve_guest_slot() -> Result<(Option<crate::node_cache::GuestSlotKeys>, f64)> {
    let started = std::time::Instant::now();
    let Some(root) = std::env::var_os("DURABLE_ACTORS_GUEST_SLOT") else {
        return Ok((None, 0.0));
    };
    if let Some(mounted) = std::env::var_os("DURABLE_ACTORS_GUEST_SLOT_MOUNTED") {
        while !tokio::fs::try_exists(&mounted).await? {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
    let mount_ms = started.elapsed().as_secs_f64() * 1000.0;
    let keys = crate::node_cache::serve_guest_slot(root.into()).await?;
    Ok((Some(keys), mount_ms))
}

async fn wait_for_token(resume: &Path) -> Result<String> {
    loop {
        if let Some(token) = read_if_present(resume).await? {
            return Ok(token.trim().to_owned());
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

async fn read_if_present(path: &std::path::Path) -> Result<Option<String>> {
    match tokio::fs::read_to_string(path).await {
        Ok(text) => Ok(Some(text)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

async fn prewarm_control_plane(url: Option<String>) -> Result<WarmControlPlane> {
    let url = url.context("spare control-plane URL required")?;
    let client = crate::control_plane::ControlPlaneClient::prewarm(&url).await?;
    Ok(WarmControlPlane { url, client })
}

pub(super) fn assigned_config(
    environment: &std::collections::HashMap<String, String>,
    runtime: crate::bundle::ActorRuntime,
) -> Result<ActorHostConfig> {
    let config = ActorHostConfig::from_lookup(|name| environment.get(name).cloned())?;
    let entrypoint = config
        .executor
        .entrypoint
        .as_deref()
        .context("missing customer entrypoint")?;
    ensure!(
        entrypoint.starts_with("/customer/")
            && (entrypoint.ends_with(".mjs") || entrypoint.ends_with(".pyz"))
            && !Path::new(&entrypoint)
                .components()
                .any(|part| matches!(part, std::path::Component::ParentDir)),
        "customer entrypoint must be a compiled module under /customer"
    );
    ensure!(
        config.executor.runtime == runtime,
        "actor artifact does not match the prewarmed executor runtime"
    );
    Ok(config)
}

#[cfg(test)]
#[path = "../../tests/unit/host/spare.rs"]
mod tests;
