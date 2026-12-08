use std::{future::Future, path::Path, sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use tokio::net::TcpListener;

use super::config::{ActorHostConfig, executor_runtime};
use super::process::{HostStartupTimings, serve_assigned_host, spawn_executor_process};
use crate::actor::{ActorExecutorListener, WarmExecutor};
use crate::bucket::WarmStorage;
use crate::litestream::{Litestream, Replicator};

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
    /// The key of the bundle the VM's snapshot already holds, installed and imported.
    pub prepared: Option<String>,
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
    let (executor, storage, mut connections, node_cache, resumed, prepared) = match resumes {
        Some(resume) => warm_across_snapshot(ipc, &ready, resume.into()).await?,
        None => warm(ipc).await?,
    };
    let Resumed { token, secrets } = resumed;
    ensure!(token.len() >= 32, "spare token is too short");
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
        let assigned = loop {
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
            connections = Some(reconnecting.await?);
            tracing::info!(
                event = "spare_connections_awaited",
                duration_ms = awaited.elapsed().as_secs_f64() * 1000.0
            );
        }
        assigned
    };
    let (control_plane, guest_keys) = connections.context("spare connections missing")?;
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
                secrets: secrets.unwrap_or(assigned.secrets),
                operation: assigned.operation,
                readiness: Some(assigned.ready),
                listener,
                executor,
                javascript,
                storage,
                control_plane,
                node_cache,
                replication,
                prepared,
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

/// `None` while a restored VM's are still opening.
type Connections = (
    Option<WarmControlPlane>,
    Option<crate::node_cache::GuestSlotKeys>,
);

type Warmed = (
    WarmExecutor,
    WarmStorage,
    Option<Connections>,
    Option<crate::node_cache::NodeCacheConnection>,
    Resumed,
    Option<String>,
);

/// What a spare is started with. A VM's spare is handed its project's secrets as it resumes, so
/// its assignment carries none; any other spare gets them with its assignment.
#[derive(serde::Deserialize)]
struct Resumed {
    token: String,
    #[serde(default)]
    secrets: Option<crate::sandbox::secrets::CustomerSecrets>,
}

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
    let resumed = Resumed {
        token,
        secrets: None,
    };
    Ok((
        executor,
        storage,
        Some((Some(control_plane?), None)),
        node_cache?,
        resumed,
        None,
    ))
}

/// A spare inside a VM template warms what survives a restore, writes `parked` to its ready file
/// and waits for the snapshot. Init takes `parked` to mean the executor is warm, and moves it
/// under the actor's memory limit before any snapshot. Each VM restored from a template gets its
/// own token in `resume`, and only then opens connections, which a snapshot can't carry:
/// [`reconnect`] does while the spare already takes its assignment.
async fn warm_across_snapshot(
    ipc: ActorExecutorListener,
    ready: &str,
    resume: std::path::PathBuf,
) -> Result<Warmed> {
    let (mut executor, storage, ()) = tokio::try_join!(
        async { tokio::time::timeout(Duration::from_secs(30), ipc.accept_warm()).await? },
        WarmStorage::new(),
        super::actor_database::warm_sqlite("/tmp/warm.sqlite3".into()),
    )?;
    // Built before the snapshot: every restored VM would otherwise load the trust roots again.
    let node_cache = crate::node_cache::NodeCacheConnection::from_env()?;
    tokio::fs::write(ready, b"parked\n").await?;
    let (resumed, prepared) = wait_for_resume(&resume, &mut executor, ready).await?;
    super::actor_database::reseed_sqlite();
    // A resumed clone reports ready before its first storage connection, which takes longer.
    storage.preconnect_in_background();
    Ok((executor, storage, None, node_cache, resumed, prepared))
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

/// A host in its own VM keeps its database on the VM's slot disk, beside the node cache that serves
/// it to the host. Init mounts the disk while the host connects; returns once the cache serves, with
/// how long the mount took to appear.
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
    // /tmp is the VM's memory, which a database's history does not fit in.
    crate::payload::spool_in(Path::new(&root).join("spool"))?;
    let control_plane_url = std::env::var("DURABLE_ACTORS_CONTROL_PLANE_URL")
        .context("DURABLE_ACTORS_CONTROL_PLANE_URL is required")?;
    let keys = crate::node_cache::serve_guest_slot(root.into(), control_plane_url).await?;
    Ok((Some(keys), mount_ms))
}

/// Waits for the VM's token and its project's secrets. A VM that a deployment's snapshot is taken
/// from is first handed the deployment's code on a disk and the secrets: it has the executor
/// import the code with them and reports `prepared`, or `failed:` with the reason.
async fn wait_for_resume(
    resume: &Path,
    executor: &mut WarmExecutor,
    ready: &str,
) -> Result<(Resumed, Option<String>)> {
    let prepare = std::env::var_os("DURABLE_ACTORS_SPARE_PREPARE_FILE");
    let mut prepared = None;
    let mut arrivals = FileArrivals::watch(resume)?;
    loop {
        if let Some(resumed) = read_if_present(resume).await? {
            tokio::fs::remove_file(resume).await?;
            return Ok((resumed_with(&resumed)?, prepared));
        }
        if let (None, Some(path)) = (&prepared, &prepare)
            && let Some(code) = read_if_present(Path::new(path)).await?
        {
            let imported = import_prepared(&code, executor).await;
            if let Err(error) = &imported {
                // Init passes the reason to the node while this host's exit powers the VM off.
                tokio::fs::write(ready, format!("failed: {error:#}\n")).await?;
            }
            prepared = Some(imported?);
            tokio::fs::remove_file(path).await?;
            tokio::fs::write(ready, b"prepared\n").await?;
        }
        arrivals.next().await;
    }
}

fn resumed_with(resumed: &str) -> Result<Resumed> {
    // The parser's own error can quote the text it rejects, which holds the secrets.
    serde_json::from_str(resumed).map_err(|_| anyhow::anyhow!("the VM's resume is malformed"))
}

#[derive(serde::Deserialize)]
struct PreparedCode {
    bundle: String,
    #[serde(default)]
    secrets: crate::sandbox::secrets::CustomerSecrets,
}

/// Has the executor import the bundle from the disk init mounted at `/customer`, with the
/// project's secrets in its environment as when a host is assigned.
async fn import_prepared(code: &str, executor: &mut WarmExecutor) -> Result<String> {
    // The parser's own error can quote the text it rejects, which holds the secrets.
    let code: PreparedCode = serde_json::from_str(code)
        .map_err(|_| anyhow::anyhow!("the code to prepare is malformed"))?;
    let bundle = crate::bundle::ActorBundle::decode(&code.bundle)?;
    ensure!(
        bundle.is_installed(Path::new("/customer")).await,
        "the VM's code disk does not hold its bundle"
    );
    let entrypoint = format!("/customer/{}", bundle.entrypoint()?);
    executor.prepare(&entrypoint, code.secrets).await?;
    Ok(bundle.key())
}

/// Files init leaves beside `path`: the spare is woken by the files themselves and polls only as
/// a fallback.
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
        // Without a watcher this is the poll it replaces.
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
