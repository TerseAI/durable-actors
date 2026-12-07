use std::{
    future::Future,
    process::Stdio,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use futures_util::{FutureExt, future::FusedFuture};
use tokio::{net::TcpListener, process::Command};
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::{error, info};

use crate::{
    actor::{ActorExecutorConnection, ActorExecutorListener},
    bucket::RAPID_OPERATION_TIMEOUT,
    bundle::ActorRuntime,
    clock::SystemClock,
    control_plane::{ActorJwtVerifier, ActorTokenPurpose, ControlPlaneClient},
    host::http::ActorHostHttpService,
};

use super::{
    ActorHost, HostEndpoint, HostId, HostLeaseMaintainer, LeaseRenewalTask,
    actor_host::{ActorPhase, ActorStatus},
    config::{ActorHostConfig, ExecutorConfig, HostNetwork, InvocationAuth, LeaseTiming},
    telemetry::HostTelemetry,
};

const HOST_TASK_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);
const HOST_ACTOR_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
const PARK_BUDGET: Duration = Duration::from_secs(10);
/// How long the executor waits for its host to attach. Falling back from Rapid can
/// spend two operation timeouts before Standard starts: the failed open, then
/// deleting the replicas that did open.
const EXECUTOR_STARTUP_TIMEOUT: Duration = RAPID_OPERATION_TIMEOUT.saturating_mul(3);

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct HostReadiness {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub initial_reply: Option<crate::payload::JsonText>,
    pub host_id: super::HostId,
    pub session_id: String,
    pub route: String,
    pub canonical_region: String,
    pub owner_epoch: u64,
    pub lease: crate::host_leases::HostLease,
}

pub async fn serve_actor_host<F>(shutdown: F) -> Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    super::protect_runtime_credentials()?;
    let timings = HostStartupTimings::start();
    let config = ActorHostConfig::from_env()?;
    serve_assigned_host(config, timings.configuration_loaded(), None, shutdown).await
}

pub(super) async fn serve_assigned_host(
    config: ActorHostConfig,
    mut timings: HostStartupTimings,
    mut warm: Option<super::spare::WarmHost>,
    shutdown: impl Future<Output = ()> + Send,
) -> Result<()> {
    let readiness = warm.as_mut().and_then(|warm| warm.readiness.take());
    let operation = warm.as_mut().and_then(|warm| warm.operation.take());
    let suspension = warm.as_mut().and_then(|warm| warm.suspension.take());
    let host_id = &config.identity.host_id;
    let prepared = match prepare_actor_host(&config, &mut timings, warm).await {
        Ok(prepared) => prepared,
        Err(error) => {
            log_startup(host_id, &timings, "failed", Some(&error));
            super::assignment::decline(readiness);
            return Err(error);
        }
    };
    let PreparedActorHostResources {
        control_plane,
        invocation_auth,
        listener,
        route,
        executor_connection,
        mut javascript,
        host,
        lease,
        renewal,
        sockets,
        credentials: _credentials,
        storage,
        database,
        telemetry,
    } = prepared;
    let mut lease_lost = renewal.lease_lost();
    let mut status = host.status();

    let data = super::data::ActorData::new(database.clone());
    let service = ActorHostHttpService::new(
        host.clone(),
        Arc::new(data),
        config.identity.session_id.clone(),
        invocation_auth,
        sockets.clone(),
    );
    let mut started = false;
    let initialized = async {
        let activation = Instant::now();
        let owner_epoch = initialize_executor(
            &executor_connection,
            &host,
            &sockets,
            &database,
            &control_plane,
            telemetry.as_ref(),
        )
        .await?;
        let mut ready = HostReadiness {
            initial_reply: None,
            host_id: host_id.clone(),
            session_id: config.identity.session_id.clone(),
            route: route.clone(),
            canonical_region: config.storage.region.clone(),
            owner_epoch,
            lease: storage.current_lease()?,
        };
        if let Some(path) = &config.ready_file {
            let temporary = path.with_extension("tmp");
            tokio::fs::write(&temporary, serde_json::to_vec(&ready)?).await?;
            tokio::fs::rename(temporary, path).await?;
        }
        let initialized_ms = activation.elapsed().as_secs_f64() * 1000.0;
        ready.initial_reply = match operation {
            Some(operation) => {
                started = true;
                Some(
                    service
                        .execute_initial(operation, owner_epoch, timings.elapsed_ms())
                        .await?,
                )
            }
            None => None,
        };
        tracing::info!(
            event = "host_activation_marks",
            initialized_ms,
            initial_call_ms = activation.elapsed().as_secs_f64() * 1000.0 - initialized_ms
        );
        ready.lease = storage.current_lease()?;
        anyhow::Ok(ready)
    }
    .await;
    let ready = match initialized {
        Ok(ready) => ready,
        Err(error) => {
            log_startup(host_id, &timings, "failed", Some(&error));
            let _ = lease.unregister().await;
            let _ = renewal.shutdown().await;
            if !started {
                super::assignment::decline(readiness);
            }
            return Err(error);
        }
    };
    let owner_epoch = ready.owner_epoch;
    let session_started = Instant::now();
    if let Some(readiness) = readiness {
        let _ = readiness.send(Ok(ready));
    }
    timings.executor_notified_at_ms = Some(timings.elapsed_ms());
    let mut lifecycle = Some(super::lifecycle::HostLifecycle::start(
        control_plane.clone(),
        owner_epoch,
        config.resources.clone(),
        executor_connection.executor(),
        database.clone(),
        host.status(),
    )?);
    let executor = executor_connection.executor();
    log_startup(host_id, &timings, "ready", None);
    let executor_stop = CancellationToken::new();
    let mut server_stop = CancellationToken::new();
    let mut server = serve_endpoints(listener, service.router(), server_stop.clone());
    let mut executor_task = Box::pin(executor_connection.run(executor_stop.clone()).fuse());
    let requested = std::sync::atomic::AtomicBool::new(false);
    let shutdown = async {
        tokio::select! { () = shutdown => {}, () = storage.stop.cancelled() => {} }
        requested.store(true, std::sync::atomic::Ordering::SeqCst);
    };
    tokio::pin!(shutdown);
    let mut lease = lease;
    let mut renewal = Some(renewal);
    let mut idle_timeout = config.idle_timeout;
    let running = RunningCode::of(&config);

    info!(%host_id, route, "durable-actors host is ready");
    let stop_result = loop {
        let stopped = wait_for_host_stop(
            server.as_mut(),
            executor_task.as_mut(),
            &mut javascript,
            shutdown.as_mut(),
            &mut lease_lost,
            &mut status,
            idle_timeout,
            suspension.as_ref().map(|suspension| &*suspension.evict),
        )
        .await;
        let idle = stopped.is_ok() && !requested.load(std::sync::atomic::Ordering::SeqCst);
        let Some(suspension) = suspension.as_ref().filter(|_| idle) else {
            break stopped;
        };
        let suspending = Instant::now();
        if let Some(lifecycle) = &lifecycle {
            lifecycle.draining();
        }
        server_stop.cancel();
        let _ = tokio::time::timeout(HOST_TASK_SHUTDOWN_TIMEOUT, server.as_mut()).await;
        // Frees the host port, which the resumed session binds again.
        drop(std::mem::replace(&mut server, Box::pin(async { Ok(()) })));
        let released = storage
            .finish(tokio::time::Instant::now() + Duration::from_secs(28))
            .await;
        // Reported once ownership is sealed, so the control plane keeps the sealed owner for the
        // actor's next wake.
        if let Some(lifecycle) = lifecycle.take() {
            lifecycle.stop().await;
        }
        if let Some(renewal) = renewal.take() {
            let _ = renewal.shutdown().await;
        }
        if let Err(error) = released {
            stop_executor(&host, &executor_stop, executor_task).await;
            return Err(error.context("suspending host could not release its actor"));
        }
        database.pause().await;
        info!(
            event = "host_suspendable",
            duration_ms = suspending.elapsed().as_secs_f64() * 1000.0
        );
        let resumed = suspend_until_resumed(
            suspension,
            &running,
            Resident {
                storage: &storage,
                control_plane: &control_plane,
                host: &host,
                database: &database,
                sockets: &sockets,
                executor: &executor,
            },
            executor_task.as_mut(),
            &mut javascript,
        )
        .await?;
        lease = resumed.lease;
        lease_lost = resumed.renewal.lease_lost();
        renewal = Some(resumed.renewal);
        lifecycle = Some(resumed.lifecycle);
        idle_timeout = resumed.idle_timeout;
        server_stop = CancellationToken::new();
        server = serve_endpoints(resumed.listener, resumed.routes, server_stop.clone());
    };
    let shutdown_started = Instant::now();
    let shutdown_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    // Keep answering until the actor is released: calls routed here meanwhile get a refusal they
    // can retry, rather than a reset whose outcome is unknown.
    let unregister_result = serve_during(server.as_mut(), async {
        if let Some(lifecycle) = &lifecycle {
            lifecycle.draining();
        }
        stop_executor(&host, &executor_stop, executor_task).await;
        drop(javascript);
        let result = storage
            .finish(shutdown_deadline - Duration::from_secs(2))
            .await;
        if result.is_ok() {
            database.park(PARK_BUDGET).await;
        }
        if let Some(lifecycle) = lifecycle.take() {
            lifecycle.stop().await;
        }
        result
    })
    .await;
    server_stop.cancel();
    let _ = tokio::time::timeout(HOST_TASK_SHUTDOWN_TIMEOUT, server).await;
    let renewal_result = match renewal {
        Some(renewal) => renewal.shutdown().await,
        None => Ok(()),
    };
    drop(lease);
    info!(
        event = "host_shutdown",
        project_id = %host.actor().project_id,
        actor_name = %host.actor().actor_name,
        active_ms = host.status().borrow().active.millis(),
        session_ms = session_started.elapsed().as_millis() as u64,
        duration_ms = shutdown_started.elapsed().as_secs_f64() * 1000.0,
        storage_released = unregister_result.is_ok(),
        error = unregister_result
            .as_ref()
            .err()
            .map(|error| format!("{error:#}"))
    );
    if let Some(telemetry) = telemetry {
        let _ = tokio::task::spawn_blocking(move || telemetry.shutdown()).await;
    }
    info!(%host_id, "durable-actors host stopped");
    stop_result?;
    renewal_result?;
    unregister_result
}

type Endpoints = std::pin::Pin<Box<dyn Future<Output = Result<()>> + Send>>;

fn serve_endpoints(
    listener: TcpListener,
    routes: axum::Router,
    stop: CancellationToken,
) -> Endpoints {
    Box::pin(async move {
        axum::serve(crate::entrypoint::accept_options(listener), routes)
            .with_graceful_shutdown(async move { stop.cancelled().await })
            .await
            .context("serve actor host endpoints")
    })
}

/// How a host that suspends instead of exiting when idle is resumed: the VM's agent snapshots it
/// once it reports `suspendable`, and the control plane later posts a new claim to `/resume`.
pub(super) struct Suspension {
    pub resume: super::assignment::ResumeSlot,
    pub ready_file: std::path::PathBuf,
    pub runtime: ActorRuntime,
    /// Asks the spare's control server to drop its connections, and its answer.
    pub reconnect: Arc<tokio::sync::Notify>,
    pub reconnected: Arc<tokio::sync::Notify>,
    /// The VM's agent needs the room: an idle host suspends now rather than at its timeout.
    pub evict: Arc<tokio::sync::Notify>,
    pub guest_keys: Option<crate::node_cache::GuestSlotKeys>,
}

/// The code and customer environment a host runs, which a resumed snapshot must still match.
#[derive(PartialEq)]
struct RunningCode {
    entrypoint: Option<String>,
    bundle: Option<String>,
    environment: std::collections::HashMap<String, String>,
}

impl RunningCode {
    fn of(config: &ActorHostConfig) -> Self {
        Self {
            entrypoint: config.executor.entrypoint.clone(),
            bundle: config
                .executor
                .bundle
                .as_ref()
                .and_then(|bundle| serde_json::to_string(bundle).ok()),
            environment: config.executor.environment.clone(),
        }
    }
}

/// What a suspended host keeps across the suspension: the executor with its resident actor and the
/// open database.
struct Resident<'a> {
    storage: &'a Arc<super::storage::HostStorage>,
    control_plane: &'a Arc<ControlPlaneClient>,
    host: &'a Arc<ActorHost>,
    database: &'a Arc<super::HostDatabase>,
    sockets: &'a Arc<super::sockets::HostSockets>,
    executor: &'a Arc<dyn crate::actor::ActorExecutor>,
}

struct ResumedSession {
    listener: TcpListener,
    routes: axum::Router,
    lease: Arc<HostLeaseMaintainer>,
    renewal: LeaseRenewalTask,
    lifecycle: super::lifecycle::HostLifecycle,
    idle_timeout: Duration,
}

/// Waits, after ownership was released, for the control plane to resume this host with a new
/// claim. A claim that does not build on the checkpoint the host sealed is refused, and the host
/// exits.
async fn suspend_until_resumed<ExecutorFuture>(
    suspension: &Suspension,
    running: &RunningCode,
    resident: Resident<'_>,
    mut executor_task: std::pin::Pin<&mut ExecutorFuture>,
    javascript: &mut tokio::process::Child,
) -> Result<ResumedSession>
where
    ExecutorFuture: Future<Output = Result<()>> + ?Sized,
{
    let (send, receive) = tokio::sync::oneshot::channel();
    *suspension.resume.lock().await = Some(send);
    suspension.reconnect.notify_one();
    let _ = tokio::time::timeout(
        HOST_TASK_SHUTDOWN_TIMEOUT,
        suspension.reconnected.notified(),
    )
    .await;
    let temporary = suspension.ready_file.with_extension("suspending");
    tokio::fs::write(&temporary, b"suspendable\n").await?;
    tokio::fs::rename(&temporary, &suspension.ready_file).await?;
    let assigned = tokio::select! {
        assigned = receive => assigned.context("resume channel closed")?,
        result = executor_task.as_mut() => anyhow::bail!("executor stopped while suspended: {result:?}"),
        status = javascript.wait() => anyhow::bail!("executor exited while suspended: {}", status?),
    };
    let started = Instant::now();
    let frozen_connections = super::frozen_connections::shut();
    let readiness = Some(assigned.ready);
    let resumed = resume(
        suspension,
        running,
        &resident,
        assigned.environment,
        assigned.operation,
        started,
    )
    .await;
    match resumed {
        Ok((session, ready)) => {
            if let Some(readiness) = readiness {
                let _ = readiness.send(Ok(ready));
            }
            info!(
                event = "host_frozen_connections_shut",
                count = frozen_connections
            );
            Ok(session)
        }
        Err(error) => {
            let stale = error.is::<super::storage::StaleSuspension>();
            info!(event = "host_resume_refused", stale, error = %format!("{error:#}"),
                duration_ms = started.elapsed().as_secs_f64() * 1000.0);
            super::assignment::decline(readiness);
            Err(error)
        }
    }
}

/// Leases need the guest's clock, which stopped at the snapshot. The node's agent sets it while
/// the control plane's resume travels, then init marks the ready file `resumed`.
async fn wait_for_guest_clock(ready_file: &std::path::Path, started: Instant) -> Result<()> {
    while tokio::fs::read_to_string(ready_file)
        .await
        .is_ok_and(|state| state.trim() == "suspendable")
    {
        anyhow::ensure!(
            started.elapsed() < Duration::from_secs(5),
            "the guest clock was not set after the resume"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    Ok(())
}

async fn resume(
    suspension: &Suspension,
    running: &RunningCode,
    resident: &Resident<'_>,
    environment: std::collections::HashMap<String, String>,
    operation: Option<crate::sandbox::assignment::InitialOperation>,
    started: Instant,
) -> Result<(ResumedSession, HostReadiness)> {
    let ms = |at: Instant| at.elapsed().as_secs_f64() * 1000.0;
    let config = super::spare::assigned_config(&environment, suspension.runtime)?;
    anyhow::ensure!(
        config.assignment.actor == *resident.host.actor(),
        "suspended host holds another actor"
    );
    // A deploy or a secret change leaves the actor's data as it was, but the snapshot still runs
    // the old code with the old environment.
    if RunningCode::of(&config) != *running {
        return Err(super::storage::StaleSuspension.into());
    }
    if let Some(keys) = &suspension.guest_keys {
        keys.set(&config.invocation_auth.public_keys)?;
    }
    let identity = &config.identity;
    resident.storage.resume(
        config.assignment.claim.clone(),
        identity.host_id.clone(),
        identity.session_id.clone(),
        config.storage.tokens.clone(),
    )?;
    resident
        .control_plane
        .reconnect(&config.control_plane.url)?;
    resident
        .control_plane
        .replace_token(&config.control_plane.host_token)?;
    let configured_ms = ms(started);
    let (listener, route, endpoint) =
        bind_host_listener(&config.network, &identity.host_id, None).await?;
    wait_for_guest_clock(&suspension.ready_file, started).await?;
    let clock_ms = ms(started);
    let (lease, renewal) = prepare_storage(
        &identity.session_id,
        &config.lease,
        &endpoint,
        resident.storage.clone(),
    )
    .await?;
    let leased_ms = ms(started);
    resident.database.rebind().await?;
    let owner_epoch = resident.host.activate().await?.owner_epoch;
    let activated_ms = ms(started);
    let service = ActorHostHttpService::new(
        resident.host.clone(),
        Arc::new(super::data::ActorData::new(resident.database.clone())),
        identity.session_id.clone(),
        invocation_verifier(&config.invocation_auth)?,
        resident.sockets.clone(),
    )
    .with_host_id(identity.host_id.clone());
    let initial_reply = match operation {
        Some(operation) => Some(
            service
                .execute_initial(operation, owner_epoch, ms(started))
                .await?,
        ),
        None => None,
    };
    let lifecycle = super::lifecycle::HostLifecycle::start(
        resident.control_plane.clone(),
        owner_epoch,
        config.resources.clone(),
        resident.executor.clone(),
        resident.database.clone(),
        resident.host.status(),
    )?;
    info!(event = "host_resumed", host_id = %identity.host_id, owner_epoch, configured_ms, clock_ms,
        leased_ms, activated_ms, duration_ms = ms(started));
    let ready = HostReadiness {
        initial_reply,
        host_id: identity.host_id.clone(),
        session_id: identity.session_id.clone(),
        route,
        canonical_region: config.storage.region.clone(),
        owner_epoch,
        lease: resident.storage.current_lease()?,
    };
    Ok((
        ResumedSession {
            listener,
            routes: service.router(),
            lease,
            renewal,
            lifecycle,
            idle_timeout: config.idle_timeout,
        },
        ready,
    ))
}

async fn initialize_executor(
    connection: &ActorExecutorConnection,
    host: &Arc<ActorHost>,
    sockets: &Arc<super::sockets::HostSockets>,
    database: &Arc<super::HostDatabase>,
    control_plane: &Arc<ControlPlaneClient>,
    telemetry: Option<&HostTelemetry>,
) -> Result<u64> {
    connection
        .mark_ready(
            host.actor().clone(),
            Some(sockets.clone()),
            Some(sockets.clone()),
            Some(database.background(host.actor().clone())),
            Some(control_plane.clone()),
            telemetry.map(HostTelemetry::log_sink),
        )
        .await?;
    Ok(host.activate().await?.owner_epoch)
}

struct PreparedActorHostResources {
    control_plane: Arc<ControlPlaneClient>,
    storage: Arc<super::storage::HostStorage>,
    credentials: DropGuard,
    sockets: Arc<super::sockets::HostSockets>,
    invocation_auth: ActorJwtVerifier,
    listener: TcpListener,
    route: String,
    executor_connection: ActorExecutorConnection,
    javascript: tokio::process::Child,
    host: Arc<ActorHost>,
    lease: Arc<HostLeaseMaintainer>,
    renewal: LeaseRenewalTask,
    database: Arc<super::HostDatabase>,
    telemetry: Option<HostTelemetry>,
}

async fn prepare_actor_host(
    config: &ActorHostConfig,
    timings: &mut HostStartupTimings,
    warm: Option<super::spare::WarmHost>,
) -> Result<PreparedActorHostResources> {
    let replication = warm
        .as_ref()
        .map(|warm| warm.replication.clone())
        .unwrap_or_else(|| Arc::new(crate::litestream::Litestream::default()));
    timings.replication_ready_at_ms = Some(timings.elapsed_ms());
    let invocation_auth = invocation_verifier(&config.invocation_auth)?;
    timings.authentication_ready_at_ms = Some(timings.elapsed_ms());
    let (warm_listener, warm_executor, warm_storage, warm_control_plane, warm_node_cache) =
        match warm {
            Some(warm) => (
                Some(warm.listener),
                Some((warm.executor, warm.javascript)),
                Some(warm.storage),
                warm.control_plane,
                warm.node_cache,
            ),
            None => (None, None, None, None, None),
        };
    let access = &config.control_plane;
    let (control_plane, (listener, route, endpoint)) = tokio::try_join!(
        async {
            match warm_control_plane.filter(|warm| warm.url == access.url) {
                Some(warm) => warm.client.with_host_token(&access.host_token),
                None => ControlPlaneClient::connect(&access.url, &access.host_token).await,
            }
        },
        bind_host_listener(&config.network, &config.identity.host_id, warm_listener),
    )?;
    timings.control_plane_ready_at_ms = Some(timings.elapsed_ms());
    let control_plane = Arc::new(control_plane);
    let node_cache = match warm_node_cache {
        Some(connection) => Some(connection),
        None => crate::node_cache::NodeCacheConnection::from_env()?,
    }
    .map(|connection| connection.authorize(control_plane.authorization()));
    let stop = CancellationToken::new();
    let credentials = stop.clone().drop_guard();
    let assignment = &config.assignment;
    let storage = Arc::new(
        super::storage::HostStorage::new(
            config.storage.clone(),
            config.identity.host_id.clone(),
            config.identity.session_id.clone(),
            control_plane.clone(),
            stop,
            warm_storage,
            assignment.actor.clone(),
        )
        .await?
        .with_claim(assignment.claim.clone())
        .with_node_cache(node_cache.clone()),
    );
    if !assignment.claim.is_new() {
        prepare_slot(storage.as_ref(), node_cache.as_ref());
    }
    let persistence = super::persistence::ActorPersistence::new(storage.clone());
    let database = super::HostDatabase::new(
        endpoint.clone(),
        storage.clone(),
        persistence,
        replication,
        node_cache.clone(),
    );
    let started = timings.started_at;
    let storage_ready = async {
        let result = prepare_storage(
            &config.identity.session_id,
            &config.lease,
            &endpoint,
            storage.clone(),
        )
        .await;
        timings.storage_ready_at_ms = Some(started.elapsed().as_secs_f64() * 1_000.0);
        let (lease, renewal) = result?;
        let result = prepare_database(&database, lease, renewal).await;
        if result.is_ok() {
            timings.database_ready_at_ms = Some(started.elapsed().as_secs_f64() * 1_000.0);
        }
        result
    };
    let executor_ready = async {
        if let Some(bundle) = &config.executor.bundle {
            storage.install_code(bundle, node_cache.as_ref()).await?;
        }
        let result = if let Some((executor, javascript)) = warm_executor {
            let entrypoint = config
                .executor
                .entrypoint
                .as_deref()
                .context("missing customer entrypoint")?;
            let connection = tokio::time::timeout(
                Duration::from_secs(60),
                executor.load(entrypoint, &config.executor.environment),
            )
            .await??;
            Ok((connection, javascript))
        } else {
            connect_executor(
                &config.executor,
                timings.started_at,
                &mut timings.javascript_spawned_at_ms,
            )
            .await
        };
        timings.executor_ready_at_ms = Some(started.elapsed().as_secs_f64() * 1_000.0);
        result
    };
    let (lease, executor) = tokio::join!(storage_ready, executor_ready);
    let (lease, renewal) = lease?;
    let (executor_connection, javascript) = match executor {
        Ok(executor) => executor,
        Err(error) => {
            let _ = lease.unregister().await;
            let _ = renewal.shutdown().await;
            return Err(error);
        }
    };
    let sockets = Arc::new(super::sockets::HostSockets::new(
        assignment.actor.clone(),
        storage.clone(),
        control_plane.clone(),
    ));
    let telemetry = HostTelemetry::from_env(control_plane.authorization())?;
    let mut host = ActorHost::new(
        endpoint,
        assignment.actor.clone(),
        executor_connection.executor(),
        database.clone(),
        sockets.clone(),
    );
    if let Some(telemetry) = &telemetry {
        host = host.with_traces(telemetry.tracer());
    }
    let host = Arc::new(host);
    timings.lease_registered_at_ms = Some(timings.elapsed_ms());
    Ok(PreparedActorHostResources {
        control_plane,
        storage,
        credentials,
        sockets,
        invocation_auth,
        listener,
        route,
        executor_connection,
        javascript,
        host,
        lease,
        renewal,
        database,
        telemetry,
    })
}

async fn prepare_storage(
    session_id: &str,
    timing: &LeaseTiming,
    endpoint: &HostEndpoint,
    storage: Arc<super::storage::HostStorage>,
) -> Result<(Arc<HostLeaseMaintainer>, LeaseRenewalTask)> {
    let lease = Arc::new(HostLeaseMaintainer::new(
        endpoint.clone(),
        session_id.to_owned(),
        storage.clone(),
        Arc::new(SystemClock),
        timing.duration,
        timing.renew_every,
    )?);
    let renewal = lease.clone().start().await?;
    Ok((lease, renewal))
}

async fn prepare_database(
    database: &super::HostDatabase,
    lease: Arc<HostLeaseMaintainer>,
    renewal: LeaseRenewalTask,
) -> Result<(Arc<HostLeaseMaintainer>, LeaseRenewalTask)> {
    if let Err(error) = database.activate().await {
        let _ = lease.unregister().await;
        let _ = renewal.shutdown().await;
        return Err(error);
    }
    Ok((lease, renewal))
}

async fn bind_host_listener(
    network: &HostNetwork,
    host_id: &HostId,
    listener: Option<TcpListener>,
) -> Result<(TcpListener, String, HostEndpoint)> {
    let listener = match listener {
        Some(listener) => listener,
        None => TcpListener::bind(network.bind).await?,
    };
    let bound = listener.local_addr()?;
    let route = network
        .route
        .clone()
        .unwrap_or_else(|| format!("http://{bound}"));
    let endpoint = HostEndpoint {
        id: host_id.clone(),
        route: route.clone(),
    };
    Ok((listener, route, endpoint))
}

fn invocation_verifier(auth: &InvocationAuth) -> Result<ActorJwtVerifier> {
    ActorJwtVerifier::for_scope(
        &auth.public_keys,
        auth.issuer.clone(),
        auth.audience.clone(),
        ActorTokenPurpose::Invocation,
        auth.max_token_lifetime,
    )
}

pub(super) struct HostStartupTimings {
    started_at: Instant,
    configuration_loaded_at_ms: f64,
    authentication_ready_at_ms: Option<f64>,
    control_plane_ready_at_ms: Option<f64>,
    storage_ready_at_ms: Option<f64>,
    database_ready_at_ms: Option<f64>,
    executor_ready_at_ms: Option<f64>,
    replication_ready_at_ms: Option<f64>,
    javascript_spawned_at_ms: Option<f64>,
    lease_registered_at_ms: Option<f64>,
    executor_notified_at_ms: Option<f64>,
}

impl HostStartupTimings {
    pub(super) fn start() -> Self {
        Self {
            started_at: Instant::now(),
            configuration_loaded_at_ms: 0.0,
            authentication_ready_at_ms: None,
            control_plane_ready_at_ms: None,
            storage_ready_at_ms: None,
            database_ready_at_ms: None,
            executor_ready_at_ms: None,
            replication_ready_at_ms: None,
            javascript_spawned_at_ms: None,
            lease_registered_at_ms: None,
            executor_notified_at_ms: None,
        }
    }

    pub(super) fn configuration_loaded(mut self) -> Self {
        self.configuration_loaded_at_ms = self.elapsed_ms();
        self
    }

    fn elapsed_ms(&self) -> f64 {
        self.started_at.elapsed().as_secs_f64() * 1_000.0
    }
}

fn log_startup(
    host_id: &HostId,
    timings: &HostStartupTimings,
    outcome: &str,
    error: Option<&anyhow::Error>,
) {
    info!(
        event = "actor_host_startup",

        %host_id,
        started_at_ms = 0,
        configuration_loaded_at_ms = timings.configuration_loaded_at_ms,
        authentication_ready_at_ms = timings.authentication_ready_at_ms,
        control_plane_ready_at_ms = timings.control_plane_ready_at_ms,
        storage_ready_at_ms = timings.storage_ready_at_ms,
        database_ready_at_ms = timings.database_ready_at_ms,
        executor_ready_at_ms = timings.executor_ready_at_ms,
        replication_ready_at_ms = timings.replication_ready_at_ms,
        javascript_spawned_at_ms = timings.javascript_spawned_at_ms,
        lease_registered_at_ms = timings.lease_registered_at_ms,
        executor_notified_at_ms = timings.executor_notified_at_ms,
        completed_at_ms = timings.elapsed_ms(),
        outcome,
        error = error.map(|error| format!("{error:#}")),
        "actor host startup completed"
    );
}

async fn connect_executor(
    executor: &ExecutorConfig,
    started_at: Instant,
    javascript_spawned_at_ms: &mut Option<f64>,
) -> Result<(ActorExecutorConnection, tokio::process::Child)> {
    let mut listener = ActorExecutorListener::bind(&executor.socket).await?;
    let javascript = spawn_executor_process(false, &mut listener, executor.runtime)?;
    *javascript_spawned_at_ms = Some(started_at.elapsed().as_secs_f64() * 1_000.0);
    Ok((listener.accept().await?, javascript))
}

async fn wait_for_host_stop<ServerFuture, ExecutorFuture, ShutdownFuture>(
    mut server: std::pin::Pin<&mut ServerFuture>,
    mut executor: std::pin::Pin<&mut ExecutorFuture>,
    javascript: &mut tokio::process::Child,
    mut shutdown: std::pin::Pin<&mut ShutdownFuture>,
    lease_lost: &mut tokio::sync::watch::Receiver<bool>,
    status: &mut tokio::sync::watch::Receiver<ActorStatus>,
    idle_timeout: Duration,
    evict: Option<&tokio::sync::Notify>,
) -> Result<()>
where
    ServerFuture: Future<Output = Result<()>> + ?Sized,
    ExecutorFuture: Future<Output = Result<()>> + ?Sized,
    ShutdownFuture: Future<Output = ()> + ?Sized,
{
    loop {
        let (phase, idle_since) = {
            let current = status.borrow_and_update();
            (current.phase, current.idle_since)
        };
        if phase == ActorPhase::Stopped {
            break Err(anyhow::anyhow!(
                "actor activation stopped; host self-fenced"
            ));
        }
        tokio::select! {
            result = server.as_mut() => break result.context("serve actor host network endpoints"),
            result = executor.as_mut() => break result.context("run JavaScript actor executor"),
            result = javascript.wait() => break Err(anyhow::anyhow!("JavaScript actor executor exited with {}", result?)),
            () = shutdown.as_mut() => break Ok(()),
            changed = lease_lost.changed() => {
                if changed.is_err() || *lease_lost.borrow() {
                    break Err(anyhow::anyhow!("host lease expired; host self-fenced"));
                }
            }
            changed = status.changed() => {
                if changed.is_err() { break Err(anyhow::anyhow!("actor status tracker stopped")); }
            }
            () = idle_elapsed(idle_since, idle_timeout) => {
                if status.has_changed().unwrap_or(true) { continue; }
                break Ok(());
            },
            () = evicted(evict) => {
                if idle_since.is_some() && !status.has_changed().unwrap_or(true) { break Ok(()); }
            },
        }
    }
}

async fn evicted(evict: Option<&tokio::sync::Notify>) {
    match evict {
        Some(evict) => evict.notified().await,
        None => std::future::pending().await,
    }
}

async fn idle_elapsed(idle_since: Option<tokio::time::Instant>, timeout: Duration) {
    match idle_since {
        Some(since) => tokio::time::sleep_until(since + timeout).await,
        None => std::future::pending().await,
    }
}

async fn serve_during<T, ServerFuture: Future + ?Sized>(
    server: std::pin::Pin<&mut ServerFuture>,
    work: impl Future<Output = T>,
) -> T {
    tokio::pin!(work);
    tokio::select! {
        result = &mut work => result,
        _ = server => work.await,
    }
}

async fn stop_executor(host: &ActorHost, stop: &CancellationToken, executor: impl FusedFuture) {
    if let Err(error) = host.drain(HOST_ACTOR_DRAIN_TIMEOUT).await {
        error!(error = %format!("{error:#}"), "actor invocations did not drain cleanly");
    }
    stop.cancel();
    executor_stopped(executor).await;
}

// The executor may be what stopped the host, and a future that has finished cannot be awaited again.
async fn executor_stopped(executor: impl FusedFuture) {
    if !executor.is_terminated() {
        let _ = tokio::time::timeout(HOST_TASK_SHUTDOWN_TIMEOUT, executor).await;
    }
}

pub(super) fn spawn_executor_process(
    generic: bool,
    listener: &mut ActorExecutorListener,
    runtime: ActorRuntime,
) -> Result<tokio::process::Child> {
    let socket = listener.socket_path().display().to_string();
    let mut command = executor_command(generic, &socket, runtime);
    // Bun cannot open a socket that its thread can block on, so it inherits its database channel.
    // A Python worker process connects its own.
    if runtime != ActorRuntime::Python {
        listener.inherit_database_channel(&mut command)?;
    }
    command.spawn().context("start actor executor")
}

fn executor_command(generic: bool, socket: &str, runtime: ActorRuntime) -> Command {
    let mut command = if runtime == ActorRuntime::Python {
        let mut command = Command::new(
            std::env::var("DURABLE_ACTORS_PYTHON").unwrap_or_else(|_| "python3".into()),
        );
        command.args(["-m", "durable_actors.host"]);
        if generic {
            command.arg("--generic");
        }
        command
    } else {
        let mut command =
            Command::new(std::env::var("DURABLE_ACTORS_BUN").unwrap_or_else(|_| "bun".into()));
        command.args([
            "--eval",
            "import(process.env.DURABLE_ACTORS_SDK_HOST ?? \"durable-actors/host\").then(module => module[process.env.DURABLE_ACTORS_GENERIC_EXECUTOR === \"1\" ? \"runGenericHost\" : \"runActorHost\"]())",
        ]);
        command
    };
    command
        .env(
            "DURABLE_ACTORS_GENERIC_EXECUTOR",
            if generic { "1" } else { "0" },
        )
        .env("DURABLE_ACTORS_EXECUTOR_SOCKET", socket)
        .env(
            "DURABLE_ACTORS_HOST_STARTUP_MS",
            EXECUTOR_STARTUP_TIMEOUT.as_millis().to_string(),
        )
        .env_remove("DURABLE_ACTORS_SPARE_TOKEN")
        .env_remove("DURABLE_ACTORS_RUNTIME_CONFIG")
        .env_remove("DURABLE_ACTORS_HOST_TOKEN")
        .env_remove("OTEL_EXPORTER_OTLP_ENDPOINT")
        .env_remove("GOOGLE_APPLICATION_CREDENTIALS")
        .stdin(Stdio::null())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    command
}

/// Lets the node start downloading the actor's newest base before the host takes ownership, so
/// the download overlaps the whole activation, crash recovery included.
fn prepare_slot(
    storage: &super::storage::HostStorage,
    node_cache: Option<&crate::node_cache::NodeCacheClient>,
) {
    use super::actor_database::ActorStorage;
    let (Some(cache), Some(slot_storage)) = (node_cache, storage.slot_storage()) else {
        return;
    };
    if cache.slot_database().is_none() {
        return;
    }
    let cache = cache.clone();
    tokio::spawn(async move {
        if let Err(error) = cache.prepare_slot(slot_storage).await {
            tracing::warn!(error = %format!("{error:#}"), "node slot prepare failed");
        }
    });
}

#[cfg(test)]
#[path = "../../tests/unit/host/process.rs"]
mod tests;
