use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail, ensure};
use futures_util::future::join_all;
use serde_json::json;
use tokio::{
    process::Child,
    sync::{Notify, Semaphore},
    task::JoinHandle,
};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

use super::{
    code_disk,
    config::SandboxdConfig,
    deployment_snapshots::{self, Code, DeploymentSnapshots},
    disks::BlankDisks,
    jail::{Jail, Limits},
    logs::{ExitNote, LogSource, relay_console, relay_host_logs},
    parked::ParkedDatabases,
    size_snapshots::SizeSnapshots,
    telemetry::{self, Sample, Telemetry},
};
use crate::{
    actor::ActorKey,
    bundle::ActorBundle,
    platform_events::sandboxes::KillReason,
    sandbox::{
        SpareHandle,
        firecracker::{
            api::{CreateVm, Inventory},
            size::{VmSize, executor_memory_max_bytes},
        },
    },
};

const VMM_OVERHEAD_MIB: u32 = 64;
const EXIT_NOTE_GRACE: Duration = Duration::from_millis(250);
/// A guest too busy to answer in time misses one usage sample.
const USAGE_TIMEOUT: Duration = Duration::from_secs(2);
/// A cell that used less CPU than this since its last sample keeps its memory figure, without
/// waking its guest.
const IDLE_CELL_USEC: u64 = 2_000;
const DEPLOYMENT_SNAPSHOT_UNUSED: Duration = Duration::from_secs(6 * 60 * 60);
const CODE_INSTALL_CHECKS: u32 = 60;
/// A host asked to stop has 28 s to seal its actor and release its lease, then 10 s to park its
/// database.
const STOP_GRACE: Duration = Duration::from_secs(45);
const KILL_WAIT: Duration = Duration::from_secs(5);
const DRAIN_POLL: Duration = Duration::from_millis(250);

pub(super) struct Vms {
    config: Arc<SandboxdConfig>,
    memory: Arc<MemoryBudget>,
    size_snapshots: Arc<SizeSnapshots>,
    code: DeploymentSnapshots,
    parked: ParkedDatabases,
    disks: Arc<BlankDisks>,
    restores: Semaphore,
    telemetry: Telemetry,
    state: Mutex<State>,
    standby_wanted: Notify,
    actors: Mutex<HashMap<ActorKey, Arc<tokio::sync::Mutex<()>>>>,
}

#[derive(Default)]
struct State {
    standby: VecDeque<StandbyVmm>,
    /// Used oldest first: a VM restored right after its actor's previous VM stopped gets other
    /// ports, so the control plane never reuses a connection pooled to the stopped one.
    free_cells: VecDeque<u32>,
    next_id: u64,
    vms: HashMap<String, Vm>,
    draining: bool,
    drain: Option<JoinHandle<()>>,
}

struct StandbyVmm {
    cell: u32,
    jail: Jail,
    vmm: Child,
}

struct Vm {
    id: u64,
    cell: u32,
    _memory: MemoryLease,
    actor: ActorKey,
    jail: Jail,
    vmm: Option<Vmm>,
    exit: ExitNote,
    tasks: Vec<AbortOnDropHandle<()>>,
    retiring: bool,
    cpu_usec: Option<(u64, Instant)>,
    cell_usec: Option<u64>,
    memory_bytes: Option<u64>,
    oom_kills: u64,
    furnished: bool,
}

/// The VMM process belongs to the task that waits for it to exit.
struct Vmm {
    signals: Signals,
    exited: JoinHandle<()>,
}

#[derive(Clone, Default)]
struct Signals {
    kill: CancellationToken,
    /// Its host was asked to stop: the VM is killed if it still runs after [`STOP_GRACE`].
    stopping: CancellationToken,
    reaped: CancellationToken,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Exit {
    Unmounted,
    Failed,
    Retired,
    Killed(KillReason),
}

impl Vms {
    pub fn new(config: Arc<SandboxdConfig>, telemetry: Telemetry) -> Arc<Self> {
        let disks = BlankDisks::new(
            config.local_images().join("slot.ext4"),
            config.blank_disks(),
            config.standby_vmms,
        );
        let memory = MemoryBudget::new(config.memory_mib);
        Arc::new(Self {
            size_snapshots: Arc::new(SizeSnapshots::new(memory.clone())),
            memory,
            code: DeploymentSnapshots::new(config.size_snapshots().join("code")),
            parked: ParkedDatabases::new(
                config.parked(),
                config.parked_retention,
                config.parked_disk_share,
            ),
            disks,
            restores: Semaphore::new(config.restore_concurrency.max(1)),
            telemetry,
            state: Mutex::new(State {
                free_cells: (1..=config.cells).collect(),
                ..State::default()
            }),
            standby_wanted: Notify::new(),
            actors: Mutex::default(),
            config,
        })
    }

    pub async fn prepare(&self) -> Result<()> {
        tokio::fs::create_dir_all(self.config.parked()).await?;
        self.code.clear().await?;
        code_disk::build_empty(&self.config).await?;
        tokio::spawn(super::jail::create_cell_cgroups(
            (1..=self.config.cells).collect(),
        ));
        tokio::spawn(self.disks.clone().refill());
        self.size_snapshots
            .get(&self.config, self.size(&self.config.default_resources))
            .await?;
        Ok(())
    }

    pub fn inventory(&self) -> Inventory {
        let state = self.state.lock().unwrap();
        Inventory {
            node: self.config.node.clone(),
            memory_mib: self.config.memory_mib,
            used_mib: self.memory.used_mib(),
            vms: state.vms.keys().cloned().collect(),
            draining: state.draining,
        }
    }

    pub async fn create(self: &Arc<Self>, request: CreateVm) -> Result<SpareHandle, CreateError> {
        let size = self.size(&request.resources);
        // A new size's snapshot is built before the VM's memory is held, so the two never add up.
        self.size_snapshots
            .get(&self.config, size)
            .await
            .map_err(CreateError::Failed)?;
        let reserved = self.reserve(&request, size)?;
        let (id, started) = (reserved.id, Instant::now());
        match self.start(&request, size, reserved).await {
            Ok(vm) => {
                tracing::info!(event = "firecracker_vm_started", vm = %request.name, size = %size.key(),
                    duration_ms = started.elapsed().as_secs_f64() * 1000.0);
                self.snapshot_code_once(request, size);
                Ok(vm)
            }
            Err(error) => {
                self.abandon(id).await;
                Err(CreateError::Failed(error))
            }
        }
    }

    /// Answers once the VM is gone, so the platform can start its actor elsewhere. Its host is
    /// asked to stop first; a VM that cannot be asked is killed at once.
    pub async fn retire(&self, name: &str) -> Retired {
        let (signals, ask) = match self.retiring(name) {
            Retiring::Unknown => return Retired::Unknown,
            Retiring::Starting => return Retired::Stopped,
            Retiring::Running(signals, ask) => (signals, ask),
        };
        if let Some(jail) = ask
            && !stop_host(name, &jail).await
        {
            signals.kill.cancel();
        }
        match tokio::time::timeout(STOP_GRACE + KILL_WAIT, signals.reaped.cancelled()).await {
            Ok(()) => Retired::Stopped,
            Err(_) => Retired::Running,
        }
    }

    /// In place of a drain already under way.
    pub fn start_drain(self: &Arc<Self>, deadline: Option<Duration>) {
        let vms = self.clone();
        let drain = tokio::spawn(async move { vms.drain(deadline).await });
        if let Some(earlier) = self.state.lock().unwrap().drain.replace(drain) {
            earlier.abort();
        }
    }

    pub fn undrain(&self) {
        let mut state = self.state.lock().unwrap();
        if let Some(drain) = state.drain.take() {
            drain.abort();
        }
        state.draining = false;
    }

    /// Takes no more VMs and lets the running ones go idle until `deadline`, then asks their hosts
    /// to stop.
    pub async fn drain(&self, deadline: Option<Duration>) {
        let deadline = deadline.unwrap_or(self.config.drain_deadline);
        self.state.lock().unwrap().draining = true;
        tracing::info!(event = "sandboxd_draining", deadline_s = deadline.as_secs());
        if self.emptied(deadline).await {
            return;
        }
        self.stop_hosts().await;
        if !self.emptied(STOP_GRACE + KILL_WAIT).await {
            tracing::warn!(
                event = "sandboxd_drain_incomplete",
                "VMs outlived the drain"
            );
        }
    }

    pub async fn maintain(self: Arc<Self>) {
        tokio::spawn(self.clone().report_usage_every(telemetry::USAGE_INTERVAL));
        let mut collect = tokio::time::interval(Duration::from_secs(60));
        loop {
            collect.tick().await;
            self.code.collect(DEPLOYMENT_SNAPSHOT_UNUSED).await;
            match self.parked.collect().await {
                Ok(disk) => telemetry::node_capacity(&self.inventory(), self.config.cells, &disk),
                Err(error) => {
                    tracing::warn!(error = %format!("{error:#}"), "parked actors not collected");
                }
            }
        }
    }

    fn retiring(&self, name: &str) -> Retiring {
        let mut state = self.state.lock().unwrap();
        let Some(vm) = state.vms.get_mut(name) else {
            return Retiring::Unknown;
        };
        let first = !std::mem::replace(&mut vm.retiring, true);
        let Some(vmm) = &vm.vmm else {
            return Retiring::Starting;
        };
        if first {
            vmm.signals.stopping.cancel();
        }
        Retiring::Running(vmm.signals.clone(), first.then(|| vm.jail.clone()))
    }

    /// Whether every VM stopped and was cleaned up within `wait`.
    async fn emptied(&self, wait: Duration) -> bool {
        let emptied = tokio::time::timeout(wait, async {
            while self.memory.used_mib() > 0 {
                tokio::time::sleep(DRAIN_POLL).await;
            }
        });
        let emptied = emptied.await.is_ok();
        if emptied {
            tracing::info!(event = "sandboxd_drained");
        }
        emptied
    }

    async fn stop_hosts(&self) {
        let running: Vec<(String, Jail)> = {
            let state = self.state.lock().unwrap();
            let running = state.vms.iter().filter_map(|(name, vm)| {
                vm.vmm.as_ref()?.signals.stopping.cancel();
                Some((name.clone(), vm.jail.clone()))
            });
            running.collect()
        };
        tracing::info!(event = "sandboxd_stopping_hosts", vms = running.len());
        join_all(running.iter().map(|(vm, jail)| stop_host(vm, jail))).await;
    }

    fn size(&self, resources: &crate::sandbox::ResourceLimits) -> VmSize {
        VmSize::of(resources).uncapped(resources, self.config.uncapped_vcpus)
    }

    fn reserve(&self, request: &CreateVm, size: VmSize) -> Result<Reserved, CreateError> {
        let mut state = self.state.lock().unwrap();
        if state.draining {
            return Err(CreateError::Unavailable("the node is draining"));
        }
        if let Some(existing) = state.vms.get(&request.name) {
            if !existing.retiring {
                return Err(CreateError::Exists);
            }
            // The control plane replaces a VM it retired under the same name; the old one is still
            // cleaned up when its VMM exits.
            let old = state.vms.remove(&request.name).expect("checked above");
            state
                .vms
                .insert(format!("{}~retired-{}", request.name, old.cell), old);
        }
        let memory = self
            .memory
            .take(size.memory_mib)
            .ok_or(CreateError::Unavailable("the node's VM memory is full"))?;
        let standby = state.standby.pop_front();
        if standby.is_some() {
            self.standby_wanted.notify_one();
        }
        let cell = match &standby {
            Some(standby) => standby.cell,
            None => state
                .free_cells
                .pop_front()
                .ok_or(CreateError::Unavailable("the node has no free VM cell"))?,
        };
        state.next_id += 1;
        let id = state.next_id;
        state.vms.insert(
            request.name.clone(),
            Vm {
                id,
                cell,
                _memory: memory,
                actor: request.actor.clone(),
                jail: Jail::placeholder(&self.config.jails(), &jail_id(cell), cell),
                vmm: None,
                exit: ExitNote::default(),
                tasks: Vec::new(),
                retiring: false,
                cpu_usec: None,
                cell_usec: None,
                memory_bytes: None,
                oom_kills: 0,
                furnished: false,
            },
        );
        Ok(Reserved { id, cell, standby })
    }

    async fn start(
        self: &Arc<Self>,
        request: &CreateVm,
        size: VmSize,
        Reserved { id, cell, standby }: Reserved,
    ) -> Result<SpareHandle> {
        let marks = Marks::start();
        let _permit = self.restores.acquire().await?;
        let queued = marks.lap();
        let (jail, standby_vmm) = self.jail(cell, standby).await?;
        let furnished = self.furnish_for(request, id, &jail, size).await?;
        let token = token();
        let prepared = marks.lap();
        let vmm = self.launch(request, &jail, standby_vmm, cell, size).await?;
        let spawned = marks.lap();
        self.wire(request, id, &jail, vmm)?;
        let wired = marks.lap();
        load_snapshot(&jail, &self.config, &furnished.memory, Some(furnished.hot)).await?;
        let loaded = marks.lap();
        let start = GuestStart {
            token: &token,
            memory_max_bytes: executor_memory_max_bytes(&request.resources),
            mount_code: furnished.code_on_disk && !furnished.from_code,
            timeout: self.config.ready_timeout,
        };
        let steps = resume(&jail, start, &request.name).await?;
        let guest = marks.lap();
        tracing::info!(event = "firecracker_vm_marks", vm = %request.name,
            queued_ms = queued, prepared_ms = prepared, spawned_ms = spawned, wired_ms = wired,
            loaded_ms = loaded, guest_ms = guest, deployment_snapshot = furnished.from_code,
            code_disk = furnished.code_on_disk, guest_clock_ms = steps.clock_ms,
            guest_limit_ms = steps.limit_ms, guest_code_ms = steps.code_ms,
            guest_mount_ms = steps.mount_ms, guest_ready_ms = steps.ready_ms);
        Ok(self.handle(&request.name, cell, token))
    }

    async fn jail(&self, cell: u32, standby: Option<StandbyVmm>) -> Result<(Jail, Option<Child>)> {
        let (jail, vmm) = match standby.and_then(StandbyVmm::alive) {
            Some(standby) => (standby.jail, Some(standby.vmm)),
            None => (
                Jail::create(&self.config.jails(), &jail_id(cell), cell).await?,
                None,
            ),
        };
        jail.link(
            &self.config.local_images().join("rootfs.ext4"),
            "rootfs.ext4",
        )
        .await?;
        Ok((jail, vmm))
    }

    /// One start per actor at a time takes its parked disk, so two never share it.
    async fn furnish_for(
        &self,
        request: &CreateVm,
        id: u64,
        jail: &Jail,
        size: VmSize,
    ) -> Result<Furnished> {
        let code = self.code_key(request);
        self.exclusively(&request.actor, async {
            let parked = self.parked.take(&request.actor);
            let furnished = self.furnish(jail, size, parked, code.as_deref()).await;
            self.parked.discard(&request.actor).await;
            if let Some(vm) = self.state.lock().unwrap().vm_mut(id) {
                vm.furnished = true;
            }
            furnished
        })
        .await
    }

    async fn launch(
        &self,
        request: &CreateVm,
        jail: &Jail,
        standby_vmm: Option<Child>,
        cell: u32,
        size: VmSize,
    ) -> Result<Child> {
        let limits = Limits {
            cpu_millis: request.resources.cpu_limit_millis,
            memory_mib: size.memory_mib + VMM_OVERHEAD_MIB,
        };
        match standby_vmm {
            Some(vmm) => {
                jail.limit(&limits).await?;
                Ok(vmm)
            }
            None => jail.spawn(&self.config.images, cell, &limits).await,
        }
    }

    fn wire(
        self: &Arc<Self>,
        request: &CreateVm,
        id: u64,
        jail: &Jail,
        mut vmm: Child,
    ) -> Result<()> {
        let exit = relay_console(&mut vmm, &request.name);
        let source = LogSource::new(&request.name, &request.actor);
        let tasks = vec![AbortOnDropHandle::new(relay_host_logs(
            jail,
            exit.clone(),
            Some(source),
        )?)];
        self.attach(id, vmm, exit, tasks)
    }

    pub async fn keep_vmms_warm(self: Arc<Self>) {
        loop {
            let cell = {
                let mut state = self.state.lock().unwrap();
                match state.standby.len() < self.config.standby_vmms {
                    true => state.free_cells.pop_front(),
                    false => None,
                }
            };
            let Some(cell) = cell else {
                self.standby_wanted.notified().await;
                continue;
            };
            match self.standby_vmm(cell).await {
                Ok(standby) => self.state.lock().unwrap().standby.push_back(standby),
                Err(error) => {
                    tracing::warn!(error = %format!("{error:#}"), cell, "standby VMM did not start");
                    self.state.lock().unwrap().free_cells.push_back(cell);
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }

    async fn standby_vmm(&self, cell: u32) -> Result<StandbyVmm> {
        let jail = Jail::create(&self.config.jails(), &jail_id(cell), cell).await?;
        let limits = Limits {
            cpu_millis: None,
            memory_mib: VMM_OVERHEAD_MIB,
        };
        let vmm = jail.spawn(&self.config.images, cell, &limits).await?;
        Ok(StandbyVmm { cell, jail, vmm })
    }

    /// The deployment's snapshot when the node built one, otherwise the size's; the deployment's
    /// code disk when the node built one, otherwise an empty one; the actor's parked disk or a
    /// blank one.
    async fn furnish(
        &self,
        jail: &Jail,
        size: VmSize,
        parked: Option<PathBuf>,
        code: Option<&str>,
    ) -> Result<Furnished> {
        let (code_disk, snapshot) = match code.and_then(|key| self.code.get(size, key)) {
            Some(code) => (Some(code.disk), code.snapshot),
            None => (None, None),
        };
        let from_code = snapshot.is_some();
        let size_snapshot = match snapshot {
            Some(snapshot) => snapshot,
            None => self.size_snapshots.get(&self.config, size).await?,
        };
        size_snapshot.link(&self.config, jail).await?;
        let code_on_disk = code_disk.is_some();
        let code_disk = code_disk.unwrap_or_else(|| code_disk::empty(&self.config));
        jail.link(&code_disk, code_disk::NAME).await?;
        let disk = match parked {
            Some(disk) => disk,
            None => self.disks.take().await?,
        };
        jail.adopt(&disk, "slot.img").await?;
        Ok(Furnished {
            memory: size_snapshot.memory,
            hot: size_snapshot.hot,
            from_code,
            code_on_disk,
        })
    }

    /// A VM starts from a snapshot built with the secrets its host is assigned.
    fn code_key(&self, request: &CreateVm) -> Option<String> {
        let bundle = ActorBundle::decode(request.code.as_deref()?).ok()?;
        let project = &request.actor.project_id;
        Some(self.code.key(project, &bundle, &request.secrets))
    }

    /// The build holds the request, and with it the project's secrets, until it ends.
    fn snapshot_code_once(self: &Arc<Self>, request: CreateVm, size: VmSize) {
        let Some(key) = self.code_key(&request) else {
            return;
        };
        if !self.code.claim(size, &key) {
            return;
        }
        let vms = self.clone();
        tokio::spawn(async move {
            let started = Instant::now();
            match vms.snapshot_code(&request, size, &key).await {
                Ok(()) => {
                    tracing::info!(event = "firecracker_deployment_snapshot_built", size = %size.key(),
                        duration_ms = started.elapsed().as_secs_f64() * 1000.0);
                }
                Err(error) => {
                    tracing::warn!(event = "firecracker_deployment_snapshot_failed",
                        error = %format!("{error:#}"), vm = %request.name,
                        project_id = %request.actor.project_id, "deployment snapshot not built");
                }
            }
        });
    }

    async fn snapshot_code(&self, request: &CreateVm, size: VmSize, key: &str) -> Result<()> {
        let bundle = request.code.as_deref().context("the VM has no code")?;
        let directory = self.code.directory(size, key);
        let disk = directory.join(code_disk::NAME);
        self.code.supersede(size, key).await;
        if self.code.get(size, key).is_none() {
            deployment_snapshots::create_private(&directory).await?;
            let files = tempfile::tempdir_in(&directory)?;
            self.installed_code(&request.name, &ActorBundle::decode(bundle)?, files.path())
                .await?;
            code_disk::build(files.path(), &disk).await?;
            drop(files);
            self.code.keep(size, key, false).await?;
        }
        let code = Code {
            bundle,
            disk: &disk,
            secrets: &request.secrets,
            memory_max_bytes: executor_memory_max_bytes(&request.resources),
        };
        deployment_snapshots::build(&self.config, &self.size_snapshots, size, code, &directory)
            .await?;
        self.code.keep(size, key, true).await
    }

    /// The code `vm`'s host installs once it is assigned its actor, written under `root`.
    async fn installed_code(&self, vm: &str, bundle: &ActorBundle, root: &Path) -> Result<()> {
        for _ in 0..CODE_INSTALL_CHECKS {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let jail = self
                .state
                .lock()
                .unwrap()
                .vms
                .get(vm)
                .map(|vm| vm.jail.clone());
            let jail = jail.context("the VM stopped before its code was read")?;
            if deployment_snapshots::read_code(&jail, bundle, root)
                .await
                .is_ok()
            {
                return Ok(());
            }
        }
        bail!("the VM did not install its code")
    }

    fn attach(
        self: &Arc<Self>,
        id: u64,
        vmm: Child,
        exit: ExitNote,
        tasks: Vec<AbortOnDropHandle<()>>,
    ) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        let vm = state.vm_mut(id).context("VM retired while starting")?;
        vm.vmm = Some(self.watch(id, vmm));
        vm.oom_kills = telemetry::oom_kills(&vm.jail.cgroup());
        vm.exit = exit;
        vm.tasks = tasks;
        ensure!(!vm.retiring, "VM retired while starting");
        Ok(())
    }

    fn superseded(&self, name: &str, actor: &ActorKey) -> bool {
        self.state
            .lock()
            .unwrap()
            .vms
            .iter()
            .any(|(other, vm)| other != name && vm.actor == *actor && vm.furnished && !vm.retiring)
    }

    async fn exclusively<T>(&self, actor: &ActorKey, work: impl Future<Output = T>) -> T {
        let lock = self
            .actors
            .lock()
            .unwrap()
            .entry(actor.clone())
            .or_default()
            .clone();
        let result = {
            let _held = lock.lock().await;
            work.await
        };
        drop(lock);
        self.actors
            .lock()
            .unwrap()
            .retain(|_, lock| Arc::strong_count(lock) > 1);
        result
    }

    /// The actor's parked files went into the jail and go with it; its next wake restores from GCS.
    async fn abandon(&self, id: u64) {
        let vm = self.state.lock().unwrap().remove(id);
        if let Some((_, mut vm)) = vm {
            if let Some(vmm) = vm.vmm.take() {
                vmm.signals.kill.cancel();
                let _ = vmm.exited.await;
            }
            self.dispose(vm).await;
        }
    }

    fn watch(self: &Arc<Self>, id: u64, mut process: Child) -> Vmm {
        let signals = Signals::default();
        let (vms, watched) = (self.clone(), signals.clone());
        let exited = tokio::spawn(async move {
            let overdue = async {
                watched.stopping.cancelled().await;
                tokio::time::sleep(STOP_GRACE).await;
            };
            tokio::select! {
                _ = process.wait() => {}
                () = watched.kill.cancelled() => {
                    let _ = process.kill().await;
                }
                () = overdue => {
                    let _ = process.kill().await;
                }
            }
            vms.reap(id).await;
            watched.reaped.cancel();
        });
        Vmm { signals, exited }
    }

    async fn reap(&self, id: u64) {
        let exited = self.state.lock().unwrap().remove(id);
        if let Some((sandbox, vm)) = exited {
            self.finish(vm, sandbox).await;
        }
    }

    async fn finish(&self, vm: Vm, sandbox: String) {
        vm.exit.settle(EXIT_NOTE_GRACE).await;
        let exit = classify(
            vm.retiring,
            vm.exit.reason().as_deref(),
            telemetry::oom_kills(&vm.jail.cgroup()) > vm.oom_kills,
        );
        tracing::info!(event = "firecracker_vm_exited", vm = %sandbox, exit = ?exit,
            retired = vm.retiring);
        let kept = match &exit {
            Exit::Unmounted => self.park(&vm, &sandbox).await,
            Exit::Failed => {
                self.telemetry
                    .killed(&vm.actor, &sandbox, KillReason::Killed);
                self.park(&vm, &sandbox).await
            }
            Exit::Killed(reason) => {
                self.telemetry.killed(&vm.actor, &sandbox, *reason);
                Ok(())
            }
            Exit::Retired => Ok(()),
        };
        if let Err(error) = kept {
            tracing::warn!(error = %format!("{error:#}"), vm = %sandbox, "idle actor not kept");
        }
        self.dispose(vm).await;
    }

    async fn park(&self, vm: &Vm, sandbox: &str) -> Result<()> {
        self.exclusively(&vm.actor, async {
            ensure!(
                !self.superseded(sandbox, &vm.actor),
                "a newer VM of the actor started"
            );
            self.parked.park(&vm.actor, &vm.jail.path("slot.img")).await
        })
        .await
    }

    /// Runs once the VM's VMM has exited.
    async fn dispose(&self, mut vm: Vm) {
        vm.tasks.clear();
        vm.jail.remove().await;
        self.state.lock().unwrap().free_cells.push_back(vm.cell);
        self.standby_wanted.notify_one();
    }

    async fn report_usage_every(self: Arc<Self>, every: Duration) {
        let mut usage = tokio::time::interval(every);
        usage.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            usage.tick().await;
            self.report_usage().await;
        }
    }

    async fn report_usage(&self) {
        let (polled, idle) = self.poll_list();
        let measured = join_all(polled.into_iter().map(|(name, jail)| async move {
            let usage = tokio::time::timeout(USAGE_TIMEOUT, jail.guest(json!({"op": "usage"})));
            Some((name, usage.await.ok()?.ok()?))
        }))
        .await;
        let samples = self.samples(measured.into_iter().flatten().collect(), idle);
        if let Err(error) = self.telemetry.usage(samples).await {
            tracing::warn!(error = %format!("{error:#}"), "VM usage not reported");
        }
    }

    fn poll_list(&self) -> (Vec<(String, Jail)>, Vec<String>) {
        let (mut polled, mut idle) = (Vec::new(), Vec::new());
        let mut state = self.state.lock().unwrap();
        for (name, vm) in state.vms.iter_mut().filter(|(_, vm)| vm.vmm.is_some()) {
            let cell_usec = telemetry::cpu_usec(&vm.jail.cgroup());
            let quiet = matches!((vm.cell_usec, cell_usec, vm.memory_bytes),
                (Some(before), Some(now), Some(_)) if now.saturating_sub(before) < IDLE_CELL_USEC);
            vm.cell_usec = cell_usec;
            match quiet {
                true => idle.push(name.clone()),
                false => polled.push((name.clone(), vm.jail.clone())),
            }
        }
        (polled, idle)
    }

    fn samples(
        &self,
        measured: Vec<(String, serde_json::Value)>,
        idle: Vec<String>,
    ) -> Vec<Sample> {
        let now = Instant::now();
        let mut state = self.state.lock().unwrap();
        let idle = idle.into_iter().filter_map(|sandbox| {
            let memory_bytes = state.vms.get(&sandbox)?.memory_bytes?;
            Some(Sample {
                sandbox,
                memory_bytes,
                cores: Some(0.0),
            })
        });
        let idle: Vec<Sample> = idle.collect();
        let mut samples: Vec<Sample> = measured
            .into_iter()
            .filter_map(|(sandbox, usage)| {
                let vm = state.vms.get_mut(&sandbox)?;
                let used = usage["cpu_usec"].as_u64()?;
                let memory_bytes = usage["memory_bytes"].as_u64()?;
                let cores = vm.cpu_usec.map(|(before, at)| {
                    used.saturating_sub(before) as f64
                        / now.duration_since(at).as_micros().max(1) as f64
                });
                vm.cpu_usec = Some((used, now));
                vm.memory_bytes = Some(memory_bytes);
                Some(Sample {
                    sandbox,
                    memory_bytes,
                    cores,
                })
            })
            .collect();
        samples.extend(idle);
        samples
    }

    fn handle(&self, name: &str, cell: u32, token: String) -> SpareHandle {
        let address = &self.config.pod_ip;
        let port = self
            .config
            .bind
            .rsplit_once(':')
            .map_or("7200", |(_, port)| port);
        SpareHandle {
            control_route: format!("http://{address}:{}", 20001 + 2 * cell),
            control_token: token,
            name: name.into(),
            resource_id: format!("{address}:{port}/{name}"),
            route: format!("http://{address}:{}", 20000 + 2 * cell),
            canonical_region: String::new(),
            node: self.config.node.clone(),
        }
    }
}

struct Reserved {
    id: u64,
    cell: u32,
    standby: Option<StandbyVmm>,
}

impl State {
    fn vm_mut(&mut self, id: u64) -> Option<&mut Vm> {
        self.vms.values_mut().find(|vm| vm.id == id)
    }

    fn remove(&mut self, id: u64) -> Option<(String, Vm)> {
        let name = self.vms.iter().find(|(_, vm)| vm.id == id)?.0.clone();
        self.vms.remove_entry(&name)
    }
}

/// The node's guest memory: VMs and snapshot builds hold a lease on their size until they end, so
/// huge pages are never promised twice.
pub(super) struct MemoryBudget {
    limit_mib: u64,
    used_mib: Mutex<u64>,
}

pub(super) struct MemoryLease {
    budget: Arc<MemoryBudget>,
    mib: u64,
}

impl MemoryBudget {
    pub fn new(limit_mib: u64) -> Arc<Self> {
        Arc::new(Self {
            limit_mib,
            used_mib: Mutex::new(0),
        })
    }

    pub fn take(self: &Arc<Self>, mib: u32) -> Option<MemoryLease> {
        let mib = u64::from(mib);
        let mut used = self.used_mib.lock().unwrap();
        if *used + mib > self.limit_mib {
            return None;
        }
        *used += mib;
        Some(MemoryLease {
            budget: self.clone(),
            mib,
        })
    }

    pub fn used_mib(&self) -> u64 {
        *self.used_mib.lock().unwrap()
    }
}

impl Drop for MemoryLease {
    fn drop(&mut self) {
        *self.budget.used_mib.lock().unwrap() -= self.mib;
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Retired {
    Stopped,
    /// Its process outlived its kill by [`KILL_WAIT`].
    Running,
    Unknown,
}

enum Retiring {
    Unknown,
    /// Its start fails, so no host runs in it.
    Starting,
    /// With its jail when its host is to be asked to stop.
    Running(Signals, Option<Jail>),
}

pub(super) enum CreateError {
    Exists,
    Unavailable(&'static str),
    Failed(anyhow::Error),
}

pub(super) async fn load_snapshot(
    jail: &Jail,
    config: &SandboxdConfig,
    memory: &Path,
    hot: Option<PathBuf>,
) -> Result<()> {
    let (memory, starts) = match config.huge_pages {
        true => {
            let starts = super::page_faults::serve(jail, memory, hot)?;
            (
                json!({"backend_type": "Uffd", "backend_path": super::page_faults::SOCKET}),
                Some(starts),
            )
        }
        false => (
            json!({"backend_type": "File", "backend_path": "memory"}),
            None,
        ),
    };
    load(jail, memory).await?;
    if let Some(starts) = starts {
        let _ = starts.await;
    }
    Ok(())
}

async fn load(jail: &Jail, memory: serde_json::Value) -> Result<()> {
    jail.api(
        "PUT",
        "/snapshot/load",
        json!({
            "snapshot_path": "vmstate",
            "mem_backend": memory,
            "resume_vm": true,
        }),
    )
    .await
}

struct Furnished {
    memory: PathBuf,
    hot: PathBuf,
    from_code: bool,
    code_on_disk: bool,
}

struct GuestStart<'a> {
    token: &'a str,
    memory_max_bytes: u64,
    /// The code is on the VM's disk but not in the snapshot it restores.
    mount_code: bool,
    timeout: Duration,
}

#[derive(Default)]
struct GuestSteps {
    clock_ms: f64,
    limit_ms: f64,
    code_ms: f64,
    mount_ms: f64,
    ready_ms: f64,
}

async fn resume(jail: &Jail, start: GuestStart<'_>, name: &str) -> Result<GuestSteps> {
    let reply = jail
        .guest(json!({
            "op": "resume",
            "realtime_ns": now_ns()?,
            "entropy": entropy()?,
            "memory_max_bytes": start.memory_max_bytes,
            "mount_code": start.mount_code,
            "token": start.token,
            "await_s": start.timeout.as_secs_f64(),
        }))
        .await?;
    correct_clock(jail, &reply, name).await?;
    let step = |key: &str| reply[key].as_f64().unwrap_or(f64::NAN);
    Ok(GuestSteps {
        clock_ms: step("clock_ms"),
        limit_ms: step("limit_ms"),
        code_ms: step("code_ms"),
        mount_ms: step("mount_ms"),
        ready_ms: step("ready_ms"),
    })
}

/// The clock a guest was given lagged by the time its request took to arrive; sets it again now
/// that the guest runs.
async fn correct_clock(jail: &Jail, reply: &serde_json::Value, name: &str) -> Result<()> {
    let now = now_ns()?;
    if let Some(guest) = reply["realtime_ns"].as_u64() {
        let offset_ms = (guest as f64 - now as f64) / 1e6;
        tracing::info!(event = "firecracker_guest_clock", vm = %name, offset_ms);
    }
    jail.guest(json!({"op": "clock", "realtime_ns": now_ns()?}))
        .await?;
    Ok(())
}

pub(super) fn now_ns() -> Result<u64> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64)
}

pub(super) fn entropy() -> Result<String> {
    let mut entropy = [0u8; 64];
    aws_lc_rs::rand::fill(&mut entropy).map_err(|_| anyhow::anyhow!("entropy unavailable"))?;
    Ok(entropy.iter().map(|byte| format!("{byte:02x}")).collect())
}

/// Its host seals its actor and exits as an idle one does.
async fn stop_host(vm: &str, jail: &Jail) -> bool {
    let asked = tokio::time::timeout(USAGE_TIMEOUT, jail.guest(json!({"op": "stop"})));
    let asked = matches!(asked.await, Ok(Ok(_)));
    if !asked {
        tracing::warn!(vm, "host not asked to stop");
    }
    asked
}

pub(super) fn classify(retiring: bool, note: Option<&str>, host_oom: bool) -> Exit {
    if retiring {
        // A retired VM whose host stopped when asked left its disk as an idle one does.
        return match note.is_some_and(|note| note.contains("unmounted")) {
            true => Exit::Unmounted,
            false => Exit::Retired,
        };
    }
    if host_oom {
        return Exit::Killed(KillReason::OutOfMemory);
    }
    match note {
        Some(note) if note.starts_with("out_of_memory") => Exit::Killed(KillReason::OutOfMemory),
        Some(note) if note.contains("unmounted") => match note.starts_with("failed") {
            true => Exit::Failed,
            false => Exit::Unmounted,
        },
        Some(_) | None => Exit::Killed(KillReason::Killed),
    }
}

impl StandbyVmm {
    fn alive(mut self) -> Option<Self> {
        matches!(self.vmm.try_wait(), Ok(None)).then_some(self)
    }
}

struct Marks(std::sync::Mutex<Instant>);

impl Marks {
    fn start() -> Self {
        Self(std::sync::Mutex::new(Instant::now()))
    }

    fn lap(&self) -> f64 {
        let mut last = self.0.lock().unwrap();
        let lap = last.elapsed().as_secs_f64() * 1000.0;
        *last = Instant::now();
        lap
    }
}

/// Jails are named by cell, not by VM: socket paths in them must stay under 108 bytes.
pub(super) fn jail_id(cell: u32) -> String {
    format!("vm{cell}")
}

fn token() -> String {
    format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )
}

impl std::fmt::Display for CreateError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Exists => formatter.write_str("VM exists"),
            Self::Unavailable(reason) => formatter.write_str(reason),
            Self::Failed(error) => write!(formatter, "{error:#}"),
        }
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/vms.rs"]
mod tests;
