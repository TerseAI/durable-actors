use std::{collections::HashMap, future::Future, path::Path, sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use tokio::net::TcpListener;

use super::config::{ActorHostConfig, executor_runtime};
use super::executor_cgroup::ExecutorCgroup;
use super::process::{HostStartupTimings, serve_assigned_host, spawn_executor_process};
use super::storage::HostLeases;
use crate::actor::{ActorExecutorListener, WarmExecutor};
use crate::bucket::WarmStorage;
use crate::control_plane::ControlPlaneClient;
use crate::host_leases::{HostLease, HostLeaseRequest};
use crate::litestream::{Litestream, Replicator};
use crate::sandbox::assignment::ASSIGNMENT_TIMEOUT;

const CLAIM_RENEWAL_DELAY: Duration = Duration::from_secs(10);

pub(super) struct WarmHost {
    /// Held only until the executor has loaded them with the actor's code.
    pub secrets: crate::sandbox::secrets::CustomerSecrets,
    pub operation: Option<crate::sandbox::assignment::InitialOperation>,
    pub readiness: Option<tokio::sync::oneshot::Sender<super::assignment::Readiness>>,
    pub listener: TcpListener,
    pub executor: WarmExecutor,
    pub javascript: tokio::process::Child,
    pub storage: WarmStorage,
    pub control_plane: Option<WarmControlPlane>,
    pub node_cache: Option<crate::node_cache::NodeCacheConnection>,
    pub replication: Arc<dyn Replicator>,
}

pub(super) struct WarmControlPlane {
    pub url: String,
    pub client: ControlPlaneClient,
}

pub async fn serve_spare(shutdown: impl Future<Output = ()> + Send + 'static) -> Result<()> {
    super::protect_runtime_credentials()?;
    let replication = Arc::new(Litestream::default());
    let socket = std::env::var("DURABLE_ACTORS_EXECUTOR_SOCKET")
        .unwrap_or_else(|_| "/tmp/durable-actors-executor.sock".into());
    let control_bind =
        std::env::var("DURABLE_ACTORS_SPARE_BIND").unwrap_or_else(|_| "0.0.0.0:7102".into());
    let control = TcpListener::bind(control_bind).await?;
    let ready = std::env::var("DURABLE_ACTORS_SPARE_READY_FILE")
        .unwrap_or_else(|_| "/tmp/durable-actors-spare-ready".into());
    let bind = std::env::var("DURABLE_ACTORS_HOST_BIND").unwrap_or_else(|_| "0.0.0.0:7101".into());
    let listener = TcpListener::bind(bind).await?;
    let mut ipc = ActorExecutorListener::bind(&socket).await?;
    let configured_runtime = std::env::var("DURABLE_ACTORS_EXECUTOR_RUNTIME").ok();
    let runtime = executor_runtime(None, configured_runtime.as_deref())?;
    let mut javascript = spawn_executor_process(true, &mut ipc, runtime)?;
    let resumes = std::env::var_os("DURABLE_ACTORS_SPARE_RESUME_FILE");
    let restored = resumes.is_some();
    let (executor, storage, mut connections, node_cache, token) = match resumes {
        Some(resume) => {
            Box::pin(warm_across_snapshot(
                ipc,
                &javascript,
                &ready,
                resume.into(),
            ))
            .await?
        }
        None => Box::pin(warm(ipc, &javascript)).await?,
    };
    ensure!(token.len() >= 32, "spare token is too short");
    let resumed = std::time::Instant::now();
    let (send, mut receive) = tokio::sync::oneshot::channel();
    let stop = tokio_util::sync::CancellationToken::new();
    let stop_guard = stop.clone().drop_guard();
    let mut server = tokio::spawn(async move {
        let router = super::assignment::router(token, send);
        axum::serve(crate::entrypoint::accept_options(control), router)
            .with_graceful_shutdown(stop.cancelled_owned())
            .await
    });
    tokio::fs::write(&ready, b"ready\n").await?;
    tokio::pin!(shutdown);
    let assigned = {
        let reconnecting = reconnect(node_cache.as_ref());
        tokio::pin!(reconnecting);
        let mut assigned = loop {
            tokio::select! {
                value = &mut receive => break value?,
                opened = &mut reconnecting, if connections.is_none() => connections = Some(opened?),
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
            }
        };
        let awaited = std::time::Instant::now();
        if connections.is_none() {
            connections = Some(keep_claim(&mut assigned.environment, reconnecting).await?);
            tracing::info!(
                event = "spare_connections_awaited",
                duration_ms = awaited.elapsed().as_secs_f64() * 1000.0
            );
        }
        assigned
    };
    let (control_plane, guest_keys) = connections.context("spare connections missing")?;
    tokio::fs::remove_file(&ready).await?;
    let mut timings = HostStartupTimings::start();
    timings.assignment_waited_ms = Some(resumed.elapsed().as_secs_f64() * 1000.0);
    let configured = assigned_config(&assigned.environment, runtime).and_then(|config| {
        if let Some(keys) = &guest_keys {
            keys.set(&assigned.environment, &config.invocation_auth.public_keys)?;
        }
        Ok(config)
    });
    let result = match configured {
        Ok(mut config) => {
            // Its guest stops recording the VM's hot memory once the host writes its readiness here.
            if restored {
                config
                    .ready_file
                    .get_or_insert_with(|| ready.clone().into());
            }
            let warm = WarmHost {
                secrets: assigned.secrets,
                operation: assigned.operation,
                readiness: Some(assigned.ready),
                listener,
                executor,
                javascript,
                storage,
                control_plane,
                node_cache,
                replication,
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

/// The node can take longer to restore a large database than the claim's lease lasts, and the host
/// renews that lease itself only once it activates.
async fn keep_claim<T>(
    environment: &mut HashMap<String, String>,
    ready: impl Future<Output = Result<T>>,
) -> Result<T> {
    tokio::pin!(ready);
    if let Ok(ready) = tokio::time::timeout(CLAIM_RENEWAL_DELAY, &mut ready).await {
        return ready;
    }
    let Ok(config) = ActorHostConfig::from_lookup(|name| environment.get(name).cloned()) else {
        return ready.await;
    };
    let Some(route) = config.network.route else {
        return ready.await;
    };
    let access = config.control_plane;
    let leases = ControlPlaneClient::connect(&access.url, &access.host_token).await?;
    let request = HostLeaseRequest {
        id: config.identity.host_id,
        session_id: config.identity.session_id,
        route,
        duration_ms: u64::try_from(config.lease.duration.as_millis())?,
    };
    let mut claim = config.assignment.claim;
    let ready = tokio::time::timeout(ASSIGNMENT_TIMEOUT, ready);
    let ready = renew_until(
        ready,
        &leases,
        &request,
        config.lease.renew_every,
        &mut claim.record.lease,
    )
    .await
    .context("the VM's slot was never supplied")??;
    environment.insert(
        "DURABLE_ACTORS_OWNERSHIP_CLAIM".into(),
        serde_json::to_string(&claim)?,
    );
    Ok(ready)
}

async fn renew_until<T>(
    done: impl Future<Output = T>,
    leases: &dyn HostLeases,
    request: &HostLeaseRequest,
    every: Duration,
    lease: &mut HostLease,
) -> T {
    let renewing = async {
        loop {
            match leases.renew_lease(request).await {
                Ok(renewed) => *lease = renewed,
                Err(error) => {
                    tracing::warn!(error = %format!("{error:#}"), "claim renewal failed");
                }
            }
            tokio::time::sleep(every).await;
        }
    };
    tokio::select! {
        done = done => done,
        () = renewing => unreachable!("claim renewal stopped"),
    }
}

type Connections = (
    Option<WarmControlPlane>,
    Option<crate::node_cache::GuestSlotKeys>,
);

type Warmed = (
    WarmExecutor,
    WarmStorage,
    Option<Connections>,
    Option<crate::node_cache::NodeCacheConnection>,
    String,
);

async fn warm(ipc: ActorExecutorListener, javascript: &tokio::process::Child) -> Result<Warmed> {
    let (warmed, control_plane, node_cache) = tokio::join!(
        async {
            tokio::try_join!(warm_executor(ipc, javascript), async {
                let storage = WarmStorage::new().await?;
                storage.preconnect().await;
                anyhow::Ok(storage)
            })
        },
        prewarm_control_plane(std::env::var("DURABLE_ACTORS_CONTROL_PLANE_URL").ok()),
        crate::node_cache::NodeCacheConnection::warm_from_env(),
    );
    let (executor, storage) = warmed?;
    let token = std::env::var("DURABLE_ACTORS_SPARE_TOKEN").context("spare token missing")?;
    Ok((
        executor,
        storage,
        Some((Some(control_plane?), None)),
        node_cache?,
        token,
    ))
}

/// Connections don't survive a snapshot, so a restored spare opens them only once it has its
/// token.
async fn warm_across_snapshot(
    ipc: ActorExecutorListener,
    javascript: &tokio::process::Child,
    ready: &str,
    resume: std::path::PathBuf,
) -> Result<Warmed> {
    let (executor, storage, ()) = tokio::try_join!(
        warm_executor(ipc, javascript),
        WarmStorage::new(),
        super::actor_database::warm_sqlite("/tmp/warm.sqlite3".into()),
    )?;
    // Built before the snapshot: every restored VM would otherwise load the trust roots again.
    let node_cache = crate::node_cache::NodeCacheConnection::from_env()?;
    tokio::fs::write(ready, b"parked\n").await?;
    let token = wait_for_token(&resume).await?;
    super::actor_database::reseed_sqlite();
    // A resumed clone reports ready before its first storage connection, which takes longer.
    storage.preconnect_in_background();
    Ok((executor, storage, None, node_cache, token))
}

async fn warm_executor(
    ipc: ActorExecutorListener,
    javascript: &tokio::process::Child,
) -> Result<WarmExecutor> {
    let executor = tokio::time::timeout(Duration::from_secs(30), ipc.accept_warm()).await??;
    if let Some(cgroup) = ExecutorCgroup::from_env() {
        cgroup.admit(javascript)?;
    }
    Ok(executor)
}

async fn reconnect(
    node_cache: Option<&crate::node_cache::NodeCacheConnection>,
) -> Result<Connections> {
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
                if let Some(cache) = node_cache {
                    cache.preconnect_code().await;
                }
            };
            let (slot, ()) = tokio::join!(serve_guest_slot(), code);
            let (keys, mount_ms) = slot?;
            let slot_ms = ms(resumed);
            if let Some(cache) = node_cache {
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
    Ok((Some(control_plane?), keys))
}

async fn serve_guest_slot() -> Result<(Option<crate::node_cache::GuestSlotKeys>, f64)> {
    let started = std::time::Instant::now();
    let Some(root) = std::env::var_os("DURABLE_ACTORS_GUEST_SLOT") else {
        return Ok((None, 0.0));
    };
    if let Some(mounted) = std::env::var_os("DURABLE_ACTORS_GUEST_SLOT_MOUNTED") {
        let mut arrivals = FileArrivals::watch(Path::new(&mounted))?;
        while !tokio::fs::try_exists(&mounted).await? {
            arrivals.next().await;
        }
    }
    let mount_ms = started.elapsed().as_secs_f64() * 1000.0;
    spool_on(&Path::new(&root).join("spool"))?;
    let control_plane = std::env::var("DURABLE_ACTORS_CONTROL_PLANE_URL").ok();
    let keys = crate::node_cache::serve_guest_slot(root.into(), control_plane).await?;
    Ok((Some(keys), mount_ms))
}

/// The VM's `/tmp` is its memory, which a restore's downloads would not fit in.
fn spool_on(directory: &Path) -> Result<()> {
    tempfile::env::override_temp_dir(directory)
        .map_err(|set| anyhow::anyhow!("temporary files already go to {}", set.display()))
}

async fn wait_for_token(resume: &Path) -> Result<String> {
    let mut arrivals = FileArrivals::watch(resume)?;
    loop {
        if let Some(token) = read_if_present(resume).await? {
            return Ok(token.trim().to_owned());
        }
        arrivals.next().await;
    }
}

struct FileArrivals(tokio::sync::mpsc::UnboundedReceiver<()>);

impl FileArrivals {
    fn watch(path: &Path) -> Result<Self> {
        let (arrived, arrivals) = tokio::sync::mpsc::unbounded_channel();
        #[cfg(target_os = "linux")]
        {
            use nix::sys::inotify::{AddWatchFlags, InitFlags, Inotify};
            let directory = path.parent().context("watched file has no directory")?;
            let changes = Inotify::init(InitFlags::IN_CLOEXEC)?;
            changes.add_watch(
                directory,
                AddWatchFlags::IN_MOVED_TO | AddWatchFlags::IN_CLOSE_WRITE,
            )?;
            std::thread::spawn(
                move || {
                    while changes.read_events().is_ok() && arrived.send(()).is_ok() {}
                },
            );
        }
        #[cfg(not(target_os = "linux"))]
        let _ = (path, arrived);
        Ok(Self(arrivals))
    }

    async fn next(&mut self) {
        if let Ok(None) = tokio::time::timeout(Duration::from_millis(20), self.0.recv()).await {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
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

fn assigned_config(
    environment: &HashMap<String, String>,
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
