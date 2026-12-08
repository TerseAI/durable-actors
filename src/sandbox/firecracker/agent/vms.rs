//! The node's VMs, one actor each, restored from the template of the actor's size with the actor's
//! parked disk, or an empty one, attached beside an empty scratch disk. A VM whose host goes idle
//! stops, and its disk is parked on the node's SSD for the actor's next wake here; its scratch disk
//! is deleted with its jail, however it stopped.

use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, ensure};
use futures_util::future::join_all;
use serde_json::json;
use tokio::{process::Child, sync::Semaphore};

use super::{
    code_disk,
    code_snapshots::{self, Code, CodeSnapshots},
    config::AgentConfig,
    disks::{self, EmptyDisks},
    jail::{IDLE_CPU_WEIGHT, Jail, Limits, cpu_weight},
    logs::{ExitNote, LogSource, relay_console, relay_host_logs},
    page_faults::{GuestMemory, Loading, Stop},
    parked::ParkedDatabases,
    telemetry::{self, Sample, Telemetry},
    templates::Templates,
};
use crate::{
    actor::ActorKey,
    bundle::ActorBundle,
    platform_events::sandboxes::KillReason,
    sandbox::{
        ResourceLimits, SpareHandle,
        firecracker::{
            api::{CreateVm, Inventory},
            shape::{VmShape, executor_memory_max_bytes},
        },
    },
};

/// Memory the VM's process may use beyond the guest's, for Firecracker itself.
const VMM_OVERHEAD_MIB: u32 = 64;
const REAP_INTERVAL: Duration = Duration::from_millis(250);
/// A guest too busy to answer in time misses one usage sample.
const USAGE_TIMEOUT: Duration = Duration::from_secs(2);
/// How long a host asked to stop gets to exit before its VM is killed. The host has 28 s to seal
/// its actor and release its lease, then 10 s to park its database.
const STOP_GRACE: Duration = Duration::from_secs(45);
/// How long a killed VM's process gets to exit.
const KILL_WAIT: Duration = Duration::from_secs(5);
const KILL_POLL: Duration = Duration::from_millis(10);
const CODE_SNAPSHOT_UNUSED: Duration = Duration::from_secs(6 * 60 * 60);
/// How long a deployment's first VM is given to install its code before a snapshot is built.
const CODE_INSTALL_CHECKS: u32 = 60;
/// The templates a node builds before a VM of their shape starts, the default size's included;
/// past them a shape's template is built as its first VM starts.
const MAX_PREPARED_TEMPLATES: usize = 32;

pub(super) struct Vms {
    config: Arc<AgentConfig>,
    templates: Arc<Templates>,
    code: CodeSnapshots,
    parked: ParkedDatabases,
    disks: Arc<EmptyDisks>,
    /// `None` where VMs get no scratch disk.
    scratch: Option<Arc<EmptyDisks>>,
    restores: Semaphore,
    /// Held by the one request for templates being built, which later ones wait behind.
    preparing: tokio::sync::Mutex<()>,
    telemetry: Telemetry,
    state: Mutex<State>,
    /// Held while a VM takes the actor's parked files or parks new ones.
    actors: Mutex<HashMap<ActorKey, Arc<tokio::sync::Mutex<()>>>>,
}

#[derive(Default)]
struct State {
    /// Started Firecracker processes waiting for a VM, oldest slot first.
    warm: VecDeque<WarmVmm>,
    /// Used oldest first: a VM restored right after its actor's previous VM stopped gets other
    /// ports, so the control plane never reuses a connection pooled to the stopped one.
    free_slots: VecDeque<u32>,
    used_mib: u64,
    reserved_cpu_millis: u64,
    draining: bool,
    /// The drain the control plane asked for, which it can call off.
    drain: Option<tokio::task::JoinHandle<()>>,
    vms: HashMap<String, Vm>,
}

/// A jailed Firecracker process with its API up and no VM yet.
struct WarmVmm {
    slot: u32,
    jail: Jail,
    vmm: Child,
}

struct Vm {
    slot: u32,
    shape: VmShape,
    /// Its actor's CPU request, which the node reserves.
    cpu_millis: u32,
    actor: ActorKey,
    jail: Jail,
    /// `None` while the VM is still starting.
    vmm: Option<Child>,
    exit: ExitNote,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    /// The platform asked for it to stop, so its exit is no kill.
    retiring: bool,
    /// When the reaper kills it, if its host was asked to stop and still runs.
    kill_at: Option<Instant>,
    cpu_usec: Option<(u64, Instant)>,
    /// The slot cgroup's out-of-memory kills before this VM started.
    oom_kills: u64,
    /// It took what the node held for its actor, so its state is newer than older VMs'.
    furnished: bool,
    memory: Arc<GuestMemory>,
    /// Why the agent killed it for its memory, if it did.
    stopped: Option<Stop>,
}

/// Why a VM stopped, read from its init's last line and its cgroup.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Exit {
    /// The host stopped; init unmounted the database, which can be parked.
    Unmounted,
    /// The host failed; init still unmounted the database, which can be parked.
    Failed,
    Retired,
    Killed(KillReason),
}

impl Vms {
    pub fn new(config: Arc<AgentConfig>, telemetry: Telemetry) -> Arc<Self> {
        // As many empty disks as warm Firecracker processes, so a burst the pool covers copies none.
        let stock = |image: &str, kind| {
            let image = config.local_images().join(image);
            EmptyDisks::new(image, config.stock(), kind, config.warm_vmms)
        };
        let scratch = (config.scratch_mib > 0).then(|| stock(disks::SCRATCH_IMAGE, "scratch"));
        let disks = stock("slot.ext4", "slot");
        Arc::new(Self {
            templates: Arc::new(Templates::new()),
            code: CodeSnapshots::new(
                config.templates().join("code"),
                config.directory.clone(),
                config.code,
            ),
            parked: ParkedDatabases::new(
                config.parked(),
                config.parked_retention,
                config.parked_disk_share,
            ),
            disks,
            scratch,
            restores: Semaphore::new(config.restore_concurrency.max(1)),
            preparing: tokio::sync::Mutex::new(()),
            telemetry,
            state: Mutex::new(State {
                free_slots: (1..=config.slots).collect(),
                ..State::default()
            }),
            actors: Mutex::default(),
            config,
        })
    }

    /// Builds the default size's template and fills the stock of empty disks.
    pub async fn prepare(&self) -> Result<()> {
        tokio::fs::create_dir_all(self.config.parked()).await?;
        self.code.clear().await?;
        code_disk::build(&HashMap::new(), &code_disk::empty(&self.config)).await?;
        let cgroups = super::jail::create_slot_cgroups(
            (1..=self.config.slots).collect(),
            self.config.numa_pin,
        );
        match self.config.numa_pin {
            // A VM started in a slot not yet pinned would run on any NUMA node.
            true => cgroups.await,
            false => {
                tokio::spawn(cgroups);
            }
        }
        tokio::spawn(self.disks.clone().restock());
        if let Some(scratch) = &self.scratch {
            tokio::spawn(scratch.clone().restock());
        }
        let shape = self.shape(&self.config.default_resources);
        let _memory = self.reserve_build(shape)?;
        self.templates.get(&self.config, shape).await?;
        Ok(())
    }

    /// Builds the templates of VMs of `resources` in the background, one at a time and behind
    /// those asked for before. Each build takes the node's build lock on its own, so a code
    /// snapshot waits for one template at most.
    pub fn prepare_templates(self: &Arc<Self>, resources: Vec<ResourceLimits>) {
        let shapes = self.shapes(&resources);
        let vms = self.clone();
        tokio::spawn(async move {
            let _turn = vms.preparing.lock().await;
            for shape in shapes {
                vms.prepare_template(shape).await;
            }
        });
    }

    pub fn inventory(&self) -> Inventory {
        let state = self.state.lock().unwrap();
        let vm_held_mib = held_mib(&state.vms);
        Inventory {
            node: self.config.node.clone(),
            memory_mib: self.config.memory_mib,
            used_mib: state.used_mib,
            held_mib: vm_held_mib.values().sum(),
            vm_held_mib,
            cpu_millis: self.config.cpu_millis,
            reserved_cpu_millis: state.reserved_cpu_millis,
            vms: state.vms.keys().cloned().collect(),
            draining: state.draining,
            disk_short: self.disk_short(),
        }
    }

    pub async fn create(self: &Arc<Self>, request: CreateVm) -> Result<SpareHandle, CreateError> {
        let shape = self.shape(&request.resources);
        let (slot, warm) = self.reserve(&request, shape)?;
        let started = Instant::now();
        match self.start(&request, shape, slot, warm).await {
            Ok(vm) => {
                tracing::info!(event = "firecracker_vm_started", vm = %request.name, shape = %shape.key(),
                    duration_ms = started.elapsed().as_secs_f64() * 1000.0);
                self.snapshot_code_once(request, shape);
                Ok(vm)
            }
            Err(error) => {
                self.abandon(&request.name).await;
                Err(CreateError::Failed(error))
            }
        }
    }

    /// Stops a VM the platform no longer wants and waits for its process to exit, so the answer
    /// says the host is gone; the reaper cleans it up. Its host is asked to stop as on a drain,
    /// and the reaper kills a VM still running after [`STOP_GRACE`], whether or not the caller
    /// still waits. A VM that cannot be asked is killed at once.
    pub async fn retire(&self, name: &str) -> Retired {
        let Some((slot, asked)) = self.retiring(name) else {
            return Retired::Unknown;
        };
        if let Some(jail) = asked
            && !stop_host(name, &jail).await
        {
            self.kill_retired(slot);
        }
        let exited = tokio::time::timeout(STOP_GRACE + KILL_WAIT, async {
            while self.runs_retired(slot) {
                tokio::time::sleep(KILL_POLL).await;
            }
        });
        match exited.await {
            Ok(()) => Retired::Stopped,
            Err(_) => Retired::Running,
        }
    }

    /// Drains in the background, in place of a drain already under way.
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

    /// Takes no more VMs and lets the running ones go idle until `deadline`, the configured one
    /// by default. Hosts still running then are asked to stop, and VMs left after
    /// [`STOP_GRACE`] are killed.
    pub async fn drain(&self, deadline: Option<Duration>) {
        let deadline = deadline.unwrap_or(self.config.drain_deadline);
        self.state.lock().unwrap().draining = true;
        tracing::info!(
            event = "firecracker_agent_draining",
            deadline_s = deadline.as_secs()
        );
        if self.emptied(deadline).await {
            return;
        }
        self.stop_hosts().await;
        if self.emptied(STOP_GRACE).await {
            return;
        }
        self.kill_all();
        self.emptied(KILL_WAIT).await;
    }

    /// Cleans up exited VMs, collects parked actors and reports usage, until the agent stops.
    pub async fn maintain(self: Arc<Self>) {
        let mut reap = tokio::time::interval(REAP_INTERVAL);
        let mut usage = tokio::time::interval(telemetry::USAGE_INTERVAL);
        let mut collect = tokio::time::interval(Duration::from_secs(60));
        let mut capacity = tokio::time::interval(super::node_capacity::INTERVAL);
        loop {
            tokio::select! {
                _ = capacity.tick() => super::node_capacity::report(self.config.clone(), self.inventory()),
                _ = reap.tick() => {
                    self.kill_unserved();
                    self.kill_overdue(Instant::now());
                    self.reap().await;
                }
                _ = usage.tick() => self.report_usage().await,
                _ = collect.tick() => {
                    self.code.collect(CODE_SNAPSHOT_UNUSED).await;
                    if let Err(error) = self.parked.collect().await {
                        tracing::warn!(error = %format!("{error:#}"), "parked actors not collected");
                    }
                }
            }
        }
    }

    /// Marks a VM retired and returns its slot. The first time, a VM whose process runs gets
    /// [`STOP_GRACE`], and its jail is returned for its host to be asked to stop.
    fn retiring(&self, name: &str) -> Option<(u32, Option<Jail>)> {
        let mut state = self.state.lock().unwrap();
        let vm = state.vms.get_mut(name)?;
        let asked = (!vm.retiring && vm.vmm.is_some()).then(|| vm.jail.clone());
        vm.retiring = true;
        if asked.is_some() {
            vm.kill_at = Some(Instant::now() + STOP_GRACE);
        }
        Some((vm.slot, asked))
    }

    /// Kills the retired VM in `slot` now.
    fn kill_retired(&self, slot: u32) {
        let now = Instant::now();
        let mut state = self.state.lock().unwrap();
        let retired = state.vms.values_mut();
        for vm in retired.filter(|vm| vm.slot == slot && vm.retiring) {
            vm.kill_at = Some(now);
        }
        drop(state);
        self.kill_overdue(now);
    }

    /// Kills the retired VMs whose time to stop is up.
    fn kill_overdue(&self, now: Instant) {
        let mut state = self.state.lock().unwrap();
        for (name, vm) in &mut state.vms {
            if vm.kill_at.is_none_or(|at| at > now) {
                continue;
            }
            vm.kill_at = None;
            if let Some(vmm) = vm.vmm.as_mut() {
                tracing::warn!(event = "firecracker_vm_stop_killed", vm = %name,
                    "retired VM killed before its host stopped");
                let _ = vmm.start_kill();
            }
        }
    }

    /// Kills the running VMs whose memory the agent gave up on: their guests wait on pages that
    /// do not come, and their pages go back to the node's pool.
    fn kill_unserved(&self) {
        let mut state = self.state.lock().unwrap();
        for (name, vm) in &mut state.vms {
            let (Some(stop), None, Some(vmm)) = (vm.memory.stop(), vm.stopped, vm.vmm.as_mut())
            else {
                continue;
            };
            if !matches!(vmm.try_wait(), Ok(None)) {
                continue;
            }
            tracing::warn!(event = "firecracker_vm_memory_stopped", vm = %name, reason = ?stop,
                shape = %vm.shape.key(), held_mib = vm.memory.held_mib(),
                "VM killed: its guest waited on memory the agent could not give");
            vm.stopped = Some(stop);
            let _ = vmm.start_kill();
        }
    }

    /// Whether the retired VM in `slot` still has a running process. One that was still starting
    /// has no guest yet, and its start fails.
    fn runs_retired(&self, slot: u32) -> bool {
        let mut state = self.state.lock().unwrap();
        state
            .vms
            .values_mut()
            .filter(|vm| vm.slot == slot && vm.retiring)
            .filter_map(|vm| vm.vmm.as_mut())
            .any(|vmm| matches!(vmm.try_wait(), Ok(None)))
    }

    /// Whether every VM stopped and was cleaned up, its disk parked, within `wait`.
    async fn emptied(&self, wait: Duration) -> bool {
        let emptied = tokio::time::timeout(wait, async {
            while self.state.lock().unwrap().used_mib > 0 {
                tokio::time::sleep(REAP_INTERVAL).await;
            }
        });
        let emptied = emptied.await.is_ok();
        if emptied {
            tracing::info!(event = "firecracker_agent_drained");
        }
        emptied
    }

    async fn stop_hosts(&self) {
        let running = self.running();
        tracing::info!(
            event = "firecracker_agent_stopping_hosts",
            vms = running.len()
        );
        join_all(running.iter().map(|(vm, jail)| stop_host(vm, jail))).await;
    }

    fn kill_all(&self) {
        let mut state = self.state.lock().unwrap();
        tracing::warn!(
            event = "firecracker_agent_killing_vms",
            vms = state.vms.len()
        );
        for vmm in state.vms.values_mut().filter_map(|vm| vm.vmm.as_mut()) {
            let _ = vmm.start_kill();
        }
    }

    fn running(&self) -> Vec<(String, Jail)> {
        let state = self.state.lock().unwrap();
        let running = state.vms.iter().filter(|(_, vm)| vm.vmm.is_some());
        running
            .map(|(name, vm)| (name.clone(), vm.jail.clone()))
            .collect()
    }

    fn shape(&self, resources: &ResourceLimits) -> VmShape {
        VmShape::of(resources).uncapped(resources, self.config.uncapped_vcpus)
    }

    /// The shapes of VMs of `resources`, each once.
    fn shapes(&self, resources: &[ResourceLimits]) -> Vec<VmShape> {
        let mut shapes = Vec::new();
        for shape in resources.iter().map(|resources| self.shape(resources)) {
            if !shapes.contains(&shape) {
                shapes.push(shape);
            }
        }
        shapes
    }

    /// A template the node has no room or memory for now is left to the shape's first VM.
    async fn prepare_template(&self, shape: VmShape) {
        if self.templates.holds(shape) {
            return;
        }
        if self.templates.count() >= MAX_PREPARED_TEMPLATES {
            return tracing::info!(event = "firecracker_template_deferred", shape = %shape.key(),
                "template left to the shape's first VM");
        }
        let built = async {
            let _memory = self.reserve_build(shape)?;
            self.templates.get(&self.config, shape).await
        };
        if let Err(error) = built.await {
            tracing::warn!(event = "firecracker_template_not_prepared", shape = %shape.key(),
                error = %format!("{error:#}"), "template left to the shape's first VM");
        }
    }

    fn reserve(
        &self,
        request: &CreateVm,
        shape: VmShape,
    ) -> Result<(u32, Option<WarmVmm>), CreateError> {
        let mut state = self.state.lock().unwrap();
        if state.draining {
            return Err(CreateError::Unavailable("the node is draining"));
        }
        if let Some(existing) = state.vms.get(&request.name) {
            if !existing.retiring {
                return Err(CreateError::Exists);
            }
            // The control plane replaces a VM it retired under the same name; the reaper still
            // cleans up the old one.
            let old = state.vms.remove(&request.name).expect("checked above");
            state
                .vms
                .insert(format!("{}~retired-{}", request.name, old.slot), old);
        }
        if self.full(&state, shape) {
            return Err(CreateError::Unavailable("the node's VM memory is full"));
        }
        let cpu_millis = request.resources.cpu_millis;
        if state.reserved_cpu_millis + u64::from(cpu_millis) > self.config.cpu_millis {
            return Err(CreateError::Unavailable(
                "the node's VM CPU is all reserved",
            ));
        }
        if self.disk_short() {
            return Err(CreateError::Unavailable("the node's disk is nearly full"));
        }
        let warm = state.warm.pop_front();
        let slot = match &warm {
            Some(warm) => warm.slot,
            None => state
                .free_slots
                .pop_front()
                .ok_or(CreateError::Unavailable("the node has no free VM slot"))?,
        };
        state.used_mib += u64::from(shape.memory_mib);
        state.reserved_cpu_millis += u64::from(cpu_millis);
        state.vms.insert(
            request.name.clone(),
            Vm {
                slot,
                shape,
                cpu_millis,
                actor: request.actor.clone(),
                jail: Jail::placeholder(&self.config.jails(), &jail_id(slot), slot),
                vmm: None,
                exit: ExitNote::default(),
                tasks: Vec::new(),
                retiring: false,
                kill_at: None,
                cpu_usec: None,
                oom_kills: 0,
                furnished: false,
                memory: Arc::default(),
                stopped: None,
            },
        );
        Ok((slot, warm))
    }

    /// Whether VMs' full sizes leave no room for one of `shape`.
    fn full(&self, state: &State, shape: VmShape) -> bool {
        state.used_mib + u64::from(shape.memory_mib) > self.config.memory_mib
    }

    /// Whether less of the node's disk is free than code builds and new VMs leave: VMs' scratch
    /// disks and databases fill only what they write, so those running may take what is left. The
    /// templates the agent builds as it starts are not held back.
    fn disk_short(&self) -> bool {
        let free = code_snapshots::free_share(&self.config.directory);
        free < self.config.code.min_free_disk_share
    }

    /// Counts a VM that builds a template or a snapshot against the node's memory until the
    /// build ends: it draws on the pool the actors' VMs do. A new size's first VM needs none for
    /// its template, which is built and gone before the VM takes the memory it reserved.
    fn reserve_build(&self, shape: VmShape) -> Result<BuildMemory<'_>> {
        let mib = u64::from(shape.memory_mib);
        let mut state = self.state.lock().unwrap();
        ensure!(!self.full(&state, shape), "the node's VM memory is full");
        state.used_mib += mib;
        Ok(BuildMemory {
            state: &self.state,
            mib,
        })
    }

    async fn start(
        self: &Arc<Self>,
        request: &CreateVm,
        shape: VmShape,
        slot: u32,
        warm: Option<WarmVmm>,
    ) -> Result<SpareHandle> {
        let marks = Marks::start();
        let _permit = self.restores.acquire().await?;
        let queued = marks.lap();
        let (jail, vmm) = match warm.and_then(WarmVmm::alive) {
            Some(warm) => (warm.jail, Some(warm.vmm)),
            None => (
                Jail::create(&self.config.jails(), &jail_id(slot), slot).await?,
                None,
            ),
        };
        jail.link(
            &self.config.local_images().join("rootfs.ext4"),
            "rootfs.ext4",
        )
        .await?;
        let code = self.code_key(request);
        let template = self
            .exclusively(&request.actor, async {
                let parked = self.parked.take(&request.actor);
                let furnished = self.furnish(&jail, shape, parked, code.as_deref()).await;
                self.parked.discard(&request.actor).await;
                if let Some(vm) = self.state.lock().unwrap().vms.get_mut(&request.name) {
                    vm.furnished = true;
                }
                furnished
            })
            .await?;
        let token = token();
        let prepared = marks.lap();
        let limits = Limits {
            cpu_weight: cpu_weight(request.resources.cpu_millis),
            cpu_millis: request.resources.cpu_limit_millis,
            memory_mib: shape.memory_mib + VMM_OVERHEAD_MIB,
        };
        let mut vmm = match vmm {
            Some(vmm) => {
                jail.limit(&limits).await?;
                vmm
            }
            None => jail.spawn(&self.config.images, slot, &limits).await?,
        };
        let spawned = marks.lap();
        let exit = relay_console(&mut vmm, &request.name);
        let source = LogSource {
            sandbox: request.name.clone(),
            actor: request.actor.clone(),
        };
        let tasks = vec![relay_host_logs(&jail, exit.clone(), Some(source))?];
        let held = self.attach(&request.name, vmm, exit, tasks)?;
        let wired = marks.lap();
        let (from_code, code_on_disk) = (template.from_code, template.code_on_disk);
        let hot = Some(template.hot);
        load_snapshot(&jail, &self.config, &template.memory, hot, held).await?;
        let loaded = marks.lap();
        let start = GuestStart {
            token: &token,
            secrets: &request.secrets,
            memory_max_bytes: executor_memory_max_bytes(&request.resources),
            mount_code: code_on_disk && !from_code,
            mount_scratch: self.scratch.is_some(),
            timeout: self.config.ready_timeout,
        };
        let steps = resume(&jail, start, &request.name).await?;
        let guest = marks.lap();
        tracing::info!(event = "firecracker_vm_marks", vm = %request.name,
            queued_ms = queued, prepared_ms = prepared, spawned_ms = spawned, wired_ms = wired,
            loaded_ms = loaded, guest_ms = guest, code_snapshot = from_code, code_disk = code_on_disk,
            guest_clock_ms = steps.clock_ms, guest_limit_ms = steps.limit_ms,
            guest_code_ms = steps.code_ms, guest_mount_ms = steps.mount_ms,
            guest_ready_ms = steps.ready_ms);
        Ok(self.handle(&request.name, slot, token))
    }

    /// Keeps [`AgentConfig::warm_vmms`] Firecracker processes started on free slots.
    pub async fn keep_vmms_warm(self: Arc<Self>) {
        loop {
            let slot = {
                let mut state = self.state.lock().unwrap();
                match state.warm.len() < self.config.warm_vmms {
                    true => state.free_slots.pop_front(),
                    false => None,
                }
            };
            let Some(slot) = slot else {
                tokio::time::sleep(REAP_INTERVAL).await;
                continue;
            };
            match self.warm_vmm(slot).await {
                Ok(warm) => self.state.lock().unwrap().warm.push_back(warm),
                Err(error) => {
                    tracing::warn!(error = %format!("{error:#}"), slot, "warm VMM did not start");
                    self.state.lock().unwrap().free_slots.push_back(slot);
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }

    async fn warm_vmm(&self, slot: u32) -> Result<WarmVmm> {
        let jail = Jail::create(&self.config.jails(), &jail_id(slot), slot).await?;
        let limits = Limits {
            cpu_weight: IDLE_CPU_WEIGHT,
            cpu_millis: None,
            memory_mib: VMM_OVERHEAD_MIB,
        };
        let vmm = jail.spawn(&self.config.images, slot, &limits).await?;
        Ok(WarmVmm { slot, jail, vmm })
    }

    /// Puts the files the VM restores from in its jail: the snapshot of its deployment's code when
    /// the node built one, otherwise its size's template, less the memory the agent serves
    /// itself; the disk of its deployment's code when the node built one, otherwise an empty one;
    /// the actor's parked disk or an empty one; and an empty scratch disk.
    async fn furnish(
        &self,
        jail: &Jail,
        shape: VmShape,
        parked: Option<PathBuf>,
        code: Option<&str>,
    ) -> Result<Furnished> {
        let (code, snapshot) = match code.and_then(|key| self.code.get(shape, key)) {
            Some(code) => (Some(code.disk), code.snapshot),
            None => (None, None),
        };
        let from_code = snapshot.is_some();
        let template = match snapshot {
            Some(snapshot) => snapshot,
            None => self.templates.get(&self.config, shape).await?,
        };
        template.link(&self.config, jail).await?;
        let empty = code_disk::empty(&self.config);
        jail.link(code.as_ref().unwrap_or(&empty), code_disk::NAME)
            .await?;
        let disk = match parked {
            Some(disk) => disk,
            None => self.disks.take().await?,
        };
        jail.adopt(&disk, "slot.img").await?;
        if let Some(scratch) = &self.scratch {
            jail.adopt(&scratch.take().await?, disks::SCRATCH).await?;
        }
        Ok(Furnished {
            memory: template.memory,
            hot: template.hot,
            from_code,
            code_on_disk: code.is_some(),
        })
    }

    /// Names the disk and snapshot a VM's code is in: one per project, bundle and set of the
    /// project's secrets, so a VM starts from a snapshot built with the secrets it is assigned.
    fn code_key(&self, request: &CreateVm) -> Option<String> {
        let bundle = ActorBundle::decode(request.code.as_deref()?).ok()?;
        let project = &request.actor.project_id;
        Some(self.code.key(project, &bundle, &request.secrets))
    }

    /// After a deployment's first VM here, builds the code disk and the snapshot its next VMs
    /// start from. The build holds the VM's request, and with it the project's secrets, until it
    /// ends.
    fn snapshot_code_once(self: &Arc<Self>, request: CreateVm, shape: VmShape) {
        let Some(key) = self.code_key(&request) else {
            return;
        };
        if !self.code.claim(shape, &key, &request.actor.project_id) {
            return;
        }
        let vms = self.clone();
        tokio::spawn(async move {
            let started = Instant::now();
            match vms.snapshot_code(&request, shape, &key).await {
                Ok(()) => {
                    tracing::info!(event = "firecracker_code_snapshot_built", shape = %shape.key(),
                        duration_ms = started.elapsed().as_secs_f64() * 1000.0);
                }
                Err(error) => {
                    tracing::warn!(event = "firecracker_code_snapshot_failed",
                        error = %format!("{error:#}"), vm = %request.name,
                        project_id = %request.actor.project_id, "code snapshot not built");
                    vms.code.failed(shape, &key, &error);
                }
            }
            vms.code.collect(CODE_SNAPSHOT_UNUSED).await;
        });
    }

    async fn snapshot_code(&self, request: &CreateVm, shape: VmShape, key: &str) -> Result<()> {
        let code = request.code.as_deref().context("the VM has no code")?;
        let directory = self.code.directory(shape, key);
        let disk = directory.join(code_disk::NAME);
        self.code.supersede(shape, key).await;
        if self.code.get(shape, key).is_none() {
            let bundle = ActorBundle::decode(code)?;
            let files = self.installed_code(&request.name, &bundle).await?;
            code_disk::build(&files, &disk).await?;
            self.code.keep(shape, key, false).await?;
            tracing::info!(event = "firecracker_code_disk_built", shape = %shape.key());
        }
        let code = Code {
            bundle: code,
            disk: &disk,
            secrets: &request.secrets,
            memory_max_bytes: executor_memory_max_bytes(&request.resources),
        };
        let _memory = self.reserve_build(shape)?;
        code_snapshots::build(&self.config, &self.templates, shape, code, &directory).await?;
        self.code.keep(shape, key, true).await
    }

    /// The code `vm`'s host installs once it is assigned its actor.
    async fn installed_code(
        &self,
        vm: &str,
        bundle: &ActorBundle,
    ) -> Result<HashMap<String, Vec<u8>>> {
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
            if let Ok(files) = code_snapshots::read_code(&jail, bundle).await {
                return Ok(files);
            }
        }
        anyhow::bail!("the VM did not install its code")
    }

    /// Hands the running process to the VM's entry, so a failed start or a retirement kills it.
    /// Returns where the memory the VM is given is counted.
    fn attach(
        &self,
        name: &str,
        vmm: Child,
        exit: ExitNote,
        tasks: Vec<tokio::task::JoinHandle<()>>,
    ) -> Result<Arc<GuestMemory>> {
        let mut state = self.state.lock().unwrap();
        let vm = state
            .vms
            .get_mut(name)
            .context("VM retired while starting")?;
        vm.vmm = Some(vmm);
        vm.oom_kills = telemetry::oom_kills(&vm.jail.cgroup());
        vm.exit = exit;
        vm.tasks = tasks;
        ensure!(!vm.retiring, "VM retired while starting");
        Ok(vm.memory.clone())
    }

    /// Whether another VM of `actor` took what the node held for it after `name` did.
    fn superseded(&self, name: &str, actor: &ActorKey) -> bool {
        self.state
            .lock()
            .unwrap()
            .vms
            .iter()
            .any(|(other, vm)| other != name && vm.actor == *actor && vm.furnished && !vm.retiring)
    }

    /// Runs `work` while no other VM of `actor` takes or parks its files on this node.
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

    /// Undoes a start that failed. Whatever the node held for the actor went into the jail and is
    /// deleted with it, scratch disk and all: the next wake restores from GCS.
    async fn abandon(&self, name: &str) {
        let vm = self.state.lock().unwrap().vms.remove(name);
        if let Some(vm) = vm {
            self.dispose(vm).await;
        }
    }

    async fn reap(&self) {
        let exited: Vec<(Vm, String)> = {
            let mut state = self.state.lock().unwrap();
            let names: Vec<String> = state
                .vms
                .iter_mut()
                .filter_map(|(name, vm)| {
                    vm.vmm
                        .as_mut()
                        .is_some_and(|vmm| !matches!(vmm.try_wait(), Ok(None)))
                        .then(|| name.clone())
                })
                .collect();
            names
                .into_iter()
                .filter_map(|name| Some((state.vms.remove(&name)?, name)))
                .collect()
        };
        for (vm, name) in exited {
            self.finish(vm, name).await;
        }
    }

    async fn finish(&self, vm: Vm, sandbox: String) {
        let exit = exit_of(
            vm.stopped,
            vm.retiring,
            vm.exit.reason().as_deref(),
            telemetry::oom_kills(&vm.jail.cgroup()) > vm.oom_kills,
        );
        tracing::info!(event = "firecracker_vm_exited", vm = %sandbox, exit = ?exit,
            retired = vm.retiring, held_mib = vm.memory.held_mib());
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

    async fn dispose(&self, mut vm: Vm) {
        if let Some(vmm) = vm.vmm.as_mut() {
            let _ = vmm.kill().await;
        }
        for task in vm.tasks.drain(..) {
            task.abort();
        }
        vm.jail.remove().await;
        if let Err(error) = super::jail::forget_connections(vm.slot).await {
            tracing::warn!(event = "firecracker_connections_not_forgotten", slot = vm.slot,
                error = %format!("{error:#}"), "the slot keeps its VM's tracked connections");
        }
        let mut state = self.state.lock().unwrap();
        state.used_mib = state
            .used_mib
            .saturating_sub(u64::from(vm.shape.memory_mib));
        state.reserved_cpu_millis = state
            .reserved_cpu_millis
            .saturating_sub(u64::from(vm.cpu_millis));
        state.free_slots.push_back(vm.slot);
    }

    async fn report_usage(&self) {
        let measured = join_all(self.running().into_iter().map(|(name, jail)| async move {
            let usage = tokio::time::timeout(USAGE_TIMEOUT, jail.guest(json!({"op": "usage"})));
            Some((name, usage.await.ok()?.ok()?))
        }))
        .await;
        let samples = self.samples(measured.into_iter().flatten().collect());
        if let Err(error) = self.telemetry.usage(samples).await {
            tracing::warn!(error = %format!("{error:#}"), "VM usage not reported");
        }
    }

    /// Each guest's answer as a sample, its CPU time turned into cores since the VM's last one.
    fn samples(&self, measured: Vec<(String, serde_json::Value)>) -> Vec<Sample> {
        let now = Instant::now();
        let mut state = self.state.lock().unwrap();
        measured
            .into_iter()
            .filter_map(|(sandbox, usage)| {
                let vm = state.vms.get_mut(&sandbox)?;
                let used = usage["cpu_usec"].as_u64()?;
                let cores = vm.cpu_usec.map(|(before, at)| {
                    used.saturating_sub(before) as f64
                        / now.duration_since(at).as_micros().max(1) as f64
                });
                vm.cpu_usec = Some((used, now));
                Some(Sample {
                    sandbox,
                    memory_bytes: usage["memory_bytes"].as_u64()?,
                    cores,
                })
            })
            .collect()
    }

    fn handle(&self, name: &str, slot: u32, token: String) -> SpareHandle {
        let address = &self.config.pod_ip;
        let port = self
            .config
            .bind
            .rsplit_once(':')
            .map_or("7200", |(_, port)| port);
        SpareHandle {
            control_route: format!("http://{address}:{}", 20001 + 2 * slot),
            control_token: token,
            name: name.into(),
            resource_id: format!("{address}:{port}/{name}"),
            route: format!("http://{address}:{}", 20000 + 2 * slot),
            canonical_region: String::new(),
            node: self.config.node.clone(),
        }
    }
}

/// What became of a VM the platform retired.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Retired {
    Stopped,
    /// Its process outlived its kill by [`KILL_WAIT`].
    Running,
    Unknown,
}

/// What each VM holds of the 2 MiB pages the agent gave it.
fn held_mib(vms: &HashMap<String, Vm>) -> HashMap<String, u64> {
    vms.iter()
        .map(|(name, vm)| (name.clone(), vm.memory.held_mib()))
        .collect()
}

/// Memory counted for a VM that builds a template or a snapshot.
struct BuildMemory<'a> {
    state: &'a Mutex<State>,
    mib: u64,
}

impl Drop for BuildMemory<'_> {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap();
        state.used_mib = state.used_mib.saturating_sub(self.mib);
    }
}

pub(super) enum CreateError {
    Exists,
    Unavailable(&'static str),
    Failed(anyhow::Error),
}

/// Loads the jail's snapshot and returns once the pages its VMs start with are in. Where the
/// agent fills guest memory it serves the VM from the snapshot's `memory` file; otherwise
/// Firecracker maps the link to it in the jail. `hot` is where the snapshot keeps the list of those pages; without one
/// the VM only gets its memory in the background.
pub(super) async fn load_snapshot(
    jail: &Jail,
    config: &AgentConfig,
    memory: &Path,
    hot: Option<PathBuf>,
    held: Arc<GuestMemory>,
) -> Result<()> {
    let (memory, starts) = match config.guest_pages.filled_by_agent() {
        true => {
            let loading = Loading {
                memory: memory.to_owned(),
                preload: config.preload_memory,
                hot,
                held,
            };
            let starts = super::page_faults::serve(jail, loading)?;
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

/// What a VM's jail was given to restore from, and where the snapshot's memory and hot pages
/// are kept.
struct Furnished {
    memory: PathBuf,
    hot: PathBuf,
    from_code: bool,
    /// Its code is on the disk it was given, which a VM not restored from the deployment's
    /// snapshot has yet to mount.
    code_on_disk: bool,
}

/// What a restored VM's init is given to start its host.
struct GuestStart<'a> {
    token: &'a str,
    /// The project's secrets, which the host holds from before it is assigned.
    secrets: &'a crate::sandbox::secrets::CustomerSecrets,
    memory_max_bytes: u64,
    mount_code: bool,
    mount_scratch: bool,
    timeout: Duration,
}

/// How long each step of a template VM's start took inside the guest.
#[derive(Default)]
struct GuestSteps {
    clock_ms: f64,
    limit_ms: f64,
    code_ms: f64,
    mount_ms: f64,
    ready_ms: f64,
}

/// Starts a VM restored from a template: init sets the clock, re-seeds the kernel's random pool,
/// caps the executor's memory at the actor's limit, hands the spare its token and the project's
/// secrets and mounts the actor's disk and the scratch disk, and the code's where the template has
/// none, while the spare opens its connections, then replies once the host is ready.
async fn resume(jail: &Jail, start: GuestStart<'_>, name: &str) -> Result<GuestSteps> {
    let reply = jail
        .guest(json!({
            "op": "resume",
            "realtime_ns": now_ns()?,
            "entropy": entropy()?,
            "memory_max_bytes": start.memory_max_bytes,
            "mount_code": start.mount_code,
            "mount_scratch": start.mount_scratch,
            "token": start.token,
            "secrets": start.secrets,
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

/// Asks a VM's init to stop its host, which seals its actor and exits as an idle one does.
async fn stop_host(vm: &str, jail: &Jail) -> bool {
    let asked = tokio::time::timeout(USAGE_TIMEOUT, jail.guest(json!({"op": "stop"})));
    let asked = matches!(asked.await, Ok(Ok(_)));
    if !asked {
        tracing::warn!(vm, "host not asked to stop");
    }
    asked
}

/// A VM the agent killed for the node's memory was not killed by its actor's limit, whatever its
/// init said last. The node ran short, so it is an eviction; a guest whose memory could not be
/// served at all was simply killed.
pub(super) fn exit_of(
    stopped: Option<Stop>,
    retiring: bool,
    note: Option<&str>,
    host_oom: bool,
) -> Exit {
    match stopped {
        Some(Stop::Starved) if !retiring => Exit::Killed(KillReason::Evicted),
        Some(Stop::Unserved) if !retiring => Exit::Killed(KillReason::Killed),
        _ => classify(retiring, note, host_oom),
    }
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

impl WarmVmm {
    /// The process, if it is still running.
    fn alive(mut self) -> Option<Self> {
        matches!(self.vmm.try_wait(), Ok(None)).then_some(self)
    }
}

/// Milliseconds spent in each phase of a VM start, for its timing event.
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

/// Jails are named by slot, not by VM: socket paths in them must stay under 108 bytes.
pub(super) fn jail_id(slot: u32) -> String {
    format!("vm{slot}")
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
