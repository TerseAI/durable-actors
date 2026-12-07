//! The node's VMs, one actor each. A VM whose actor goes idle is snapshotted to the node's SSD
//! and stops; the actor's next wake on this node restores that snapshot and resumes where it left
//! off. Without a usable snapshot, a VM is restored from the template of the actor's size with the
//! actor's parked disk, or an empty one, attached.

use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, ensure};
use serde_json::json;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    net::UnixListener,
    process::Child,
    sync::Semaphore,
};

use super::{
    config::AgentConfig,
    disks::EmptyDisks,
    jail::{Jail, Limits},
    logs::{ExitNote, relay_console, relay_host_logs},
    parked::{Parked, ParkedDatabases, SnapshotInfo},
    telemetry::{self, Measured, Telemetry},
    templates::Templates,
};
use crate::{
    actor::ActorKey,
    platform_events::sandboxes::KillReason,
    sandbox::{
        SpareHandle,
        firecracker::{
            api::{CreateVm, Inventory},
            shape::VmShape,
        },
    },
};

/// Memory the VM's process may use beyond the guest's, for Firecracker itself.
const VMM_OVERHEAD_MIB: u32 = 64;
const REAP_INTERVAL: Duration = Duration::from_millis(250);
/// The port the guest's init asks on, once the host went idle, for the VM to be suspended.
const SUSPEND_PORT: u32 = 9002;
/// The snapshot a suspending VM writes, beside the files it was restored from.
const NEXT_VMSTATE: &str = "vmstate.next";
const NEXT_MEMORY: &str = "memory.next";
const CHANGED_MEMORY: &str = "memory.changed";
/// How long a VM asked to go idle has before it is asked again.
const EVICT_RETRY: Duration = Duration::from_secs(5);

pub(super) struct Vms {
    config: Arc<AgentConfig>,
    templates: Arc<Templates>,
    parked: ParkedDatabases,
    disks: Arc<EmptyDisks>,
    restores: Semaphore,
    telemetry: Telemetry,
    http: reqwest::Client,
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
    draining: bool,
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
    actor: ActorKey,
    jail: Jail,
    token: String,
    /// `None` while the VM is still starting.
    vmm: Option<Child>,
    exit: ExitNote,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    /// The platform asked for it to stop, so its exit is no kill.
    retiring: bool,
    /// Its snapshot is written; it was stopped to be resumed later.
    suspended: bool,
    suspending: bool,
    cpu_usec: Option<(u64, Instant)>,
    /// The slot cgroup's out-of-memory kills before this VM started.
    oom_kills: u64,
    started: Instant,
    /// When the agent last asked its host to go idle, to make room.
    evicted: Option<Instant>,
    /// It ignored an earlier ask to go idle, so asking again frees nothing yet.
    busy: bool,
    /// It took what the node held for its actor, so its state is newer than older VMs'.
    furnished: bool,
    /// Its memory file is its own, restored from its actor's snapshot, not a template's.
    own_memory: bool,
}

/// A started VM, and whether it is the actor's suspended host, to resume rather than assign.
pub(super) struct Started {
    pub handle: SpareHandle,
    pub resumed: bool,
}

/// What the VM is restored from.
struct Furnished {
    resumed: bool,
    token: String,
}

/// Why a VM stopped, read from its init's last line and its cgroup.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Exit {
    Suspended,
    /// The host stopped; init unmounted the database, which can be parked.
    Unmounted,
    Retired,
    Killed(KillReason),
}

impl Vms {
    pub fn new(config: Arc<AgentConfig>, telemetry: Telemetry) -> Arc<Self> {
        // As many empty disks as warm Firecracker processes, so a burst the pool covers copies none.
        let disks = EmptyDisks::new(
            config.local_images().join("slot.ext4"),
            config.stock(),
            config.warm_vmms,
        );
        Arc::new(Self {
            templates: Arc::new(Templates::new()),
            parked: ParkedDatabases::new(
                config.parked(),
                config.parked_retention,
                config.parked_disk_share,
            ),
            disks,
            restores: Semaphore::new(config.restore_concurrency.max(1)),
            telemetry,
            http: reqwest::Client::new(),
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
        let cgroups =
            super::jail::create_slot_cgroups((1..=self.config.slots).collect(), self.config.numa_pin);
        match self.config.numa_pin {
            // A VM started in a slot not yet pinned would run on any NUMA node.
            true => cgroups.await,
            false => {
                tokio::spawn(cgroups);
            }
        }
        tokio::spawn(self.disks.clone().restock());
        self.templates
            .get(&self.config, VmShape::of(&self.config.default_resources))
            .await?;
        Ok(())
    }

    pub fn inventory(&self) -> Inventory {
        let state = self.state.lock().unwrap();
        Inventory {
            node: self.config.node.clone(),
            memory_mib: self.config.memory_mib,
            used_mib: state.used_mib,
            vms: state.vms.keys().cloned().collect(),
            draining: state.draining,
        }
    }

    pub fn drain(&self, draining: bool) {
        self.state.lock().unwrap().draining = draining;
    }

    pub async fn create(self: &Arc<Self>, request: CreateVm) -> Result<Started, CreateError> {
        let shape = VmShape::of(&request.resources);
        let (slot, warm) = self.reserve(&request, shape)?;
        let started = Instant::now();
        match self.start(&request, shape, slot, warm).await {
            Ok(vm) => {
                tracing::info!(event = "firecracker_vm_started", vm = %request.name, shape = %shape.key(),
                    resumed = vm.resumed, duration_ms = started.elapsed().as_secs_f64() * 1000.0);
                Ok(vm)
            }
            Err(error) => {
                self.abandon(&request.name).await;
                Err(CreateError::Failed(error))
            }
        }
    }

    /// Stops a VM the platform no longer wants; the reaper cleans it up.
    pub async fn retire(&self, name: &str) -> bool {
        let mut state = self.state.lock().unwrap();
        let Some(vm) = state.vms.get_mut(name) else {
            return false;
        };
        vm.retiring = true;
        if let Some(vmm) = vm.vmm.as_mut() {
            let _ = vmm.start_kill();
        }
        true
    }

    /// Hands the control plane's resume to the VM's host over the node's own network, so the
    /// request rides the control plane's pooled connection to the agent.
    pub async fn forward_resume(
        &self,
        name: &str,
        authorization: &str,
        body: axum::body::Bytes,
    ) -> Result<(u16, axum::body::Bytes)> {
        let route = {
            let state = self.state.lock().unwrap();
            self.control_route(state.vms.get(name).context("no such VM")?.slot)
        };
        let started = Instant::now();
        let response = self
            .http
            .post(format!("{route}/resume"))
            .header("authorization", authorization)
            .header("content-type", "application/json")
            .body(body)
            .timeout(Duration::from_secs(120))
            .send()
            .await?;
        let status = response.status().as_u16();
        let body = response.bytes().await?;
        tracing::info!(event = "firecracker_vm_resume_forwarded", vm = %name, status,
            duration_ms = started.elapsed().as_secs_f64() * 1000.0);
        Ok((status, body))
    }

    /// Cleans up exited VMs, collects parked actors and reports usage, until the agent stops.
    pub async fn maintain(self: Arc<Self>) {
        let mut reap = tokio::time::interval(REAP_INTERVAL);
        let mut usage = tokio::time::interval(telemetry::USAGE_INTERVAL);
        let mut collect = tokio::time::interval(Duration::from_secs(60));
        loop {
            tokio::select! {
                _ = reap.tick() => {
                    self.reap().await;
                    self.evict().await;
                }
                _ = usage.tick() => self.report_usage().await,
                _ = collect.tick() => {
                    if let Err(error) = self.parked.collect().await {
                        tracing::warn!(error = %format!("{error:#}"), "parked actors not collected");
                    }
                }
            }
        }
    }

    /// Asks the hosts of the least recently started VMs to go idle, which suspends them, while
    /// more VMs run than the node keeps resident or they hold more than its share of memory.
    async fn evict(&self) {
        let asks: Vec<(String, String, String)> = {
            let mut guard = self.state.lock().unwrap();
            let state = &mut *guard;
            let limit = (self.config.memory_mib as f64 * self.config.evict_memory_share) as u64;
            let mut used = state.used_mib;
            let mut resident: Vec<(&String, &mut Vm)> = state
                .vms
                .iter_mut()
                .filter(|(_, vm)| vm.vmm.is_some() && !vm.retiring && !vm.suspending)
                .collect();
            resident.sort_by_key(|(_, vm)| vm.started);
            let mut count = resident.len();
            let mut asks = Vec::new();
            for (name, vm) in resident {
                if count <= self.config.max_resident && used <= limit {
                    break;
                }
                if !vm
                    .evicted
                    .is_some_and(|asked| asked.elapsed() < EVICT_RETRY)
                {
                    vm.busy |= vm.evicted.is_some();
                    vm.evicted = Some(Instant::now());
                    asks.push((name.clone(), self.control_route(vm.slot), vm.token.clone()));
                }
                if !vm.busy {
                    count -= 1;
                    used = used.saturating_sub(u64::from(vm.shape.memory_mib));
                }
            }
            asks
        };
        for (name, route, token) in asks {
            let http = self.http.clone();
            tokio::spawn(async move {
                let asked = http
                    .post(format!("{route}/idle"))
                    .bearer_auth(token)
                    .timeout(Duration::from_secs(5))
                    .send()
                    .await
                    .and_then(reqwest::Response::error_for_status);
                if let Err(error) = asked {
                    tracing::warn!(%error, vm = %name, "VM not asked to go idle");
                }
            });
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
            // The control plane replaces a VM it retired under the same name, such as a suspended
            // host that refused to resume; the reaper still cleans up the old one.
            let old = state.vms.remove(&request.name).expect("checked above");
            state
                .vms
                .insert(format!("{}~retired-{}", request.name, old.slot), old);
        }
        if state.used_mib + u64::from(shape.memory_mib) > self.config.memory_mib {
            return Err(CreateError::Unavailable("the node's VM memory is full"));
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
        state.vms.insert(
            request.name.clone(),
            Vm {
                slot,
                shape,
                actor: request.actor.clone(),
                jail: Jail::placeholder(&self.config.jails(), &jail_id(slot), slot),
                token: String::new(),
                vmm: None,
                exit: ExitNote::default(),
                tasks: Vec::new(),
                retiring: false,
                suspended: false,
                suspending: false,
                cpu_usec: None,
                oom_kills: 0,
                started: Instant::now(),
                evicted: None,
                busy: false,
                furnished: false,
                own_memory: false,
            },
        );
        Ok((slot, warm))
    }

    async fn start(
        self: &Arc<Self>,
        request: &CreateVm,
        shape: VmShape,
        slot: u32,
        warm: Option<WarmVmm>,
    ) -> Result<Started> {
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
        let Furnished { resumed, token } = self
            .exclusively(&request.actor, async {
                let parked = self.parked.take(&request.actor);
                let furnished = self.furnish(&jail, shape, parked).await;
                self.parked.discard(&request.actor).await;
                if let Some(vm) = self.state.lock().unwrap().vms.get_mut(&request.name) {
                    vm.furnished = true;
                    vm.own_memory = furnished.as_ref().is_ok_and(|furnished| furnished.resumed);
                }
                furnished
            })
            .await?;
        let prepared = marks.lap();
        let limits = Limits {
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
        let tasks = vec![
            relay_host_logs(&jail, exit.clone())?,
            self.clone().await_suspension(&jail, &request.name)?,
        ];
        self.attach(&request.name, vmm, exit, tasks, &token)?;
        let wired = marks.lap();
        load_snapshot(&jail).await?;
        let loaded = marks.lap();
        let steps = match resumed {
            // The host waits for the clock before it resumes, so the control plane's resume and
            // this travel at once.
            true => {
                self.clone().wake_in_background(jail, request.name.clone());
                GuestSteps::default()
            }
            false => resume(&jail, &token, self.config.ready_timeout, &request.name).await?,
        };
        let guest = marks.lap();
        tracing::info!(event = "firecracker_vm_marks", vm = %request.name, resumed,
            queued_ms = queued, prepared_ms = prepared, spawned_ms = spawned, wired_ms = wired,
            loaded_ms = loaded, guest_ms = guest, guest_clock_ms = steps.clock_ms,
            guest_mount_ms = steps.mount_ms, guest_ready_ms = steps.ready_ms);
        Ok(Started {
            handle: self.handle(&request.name, slot, token, resumed),
            resumed,
        })
    }

    fn wake_in_background(self: Arc<Self>, jail: Jail, name: String) {
        tokio::spawn(async move {
            let started = Instant::now();
            if let Err(error) = wake(&jail, &name).await {
                tracing::warn!(error = %format!("{error:#}"), vm = %name, "resumed VM did not wake");
                self.retire(&name).await;
                return;
            }
            tracing::info!(event = "firecracker_vm_woken", vm = %name,
                duration_ms = started.elapsed().as_secs_f64() * 1000.0);
        });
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
            cpu_millis: None,
            memory_mib: VMM_OVERHEAD_MIB,
        };
        let vmm = jail.spawn(&self.config.images, slot, &limits).await?;
        Ok(WarmVmm { slot, jail, vmm })
    }

    /// Puts the files the VM restores from in its jail: the actor's own snapshot and disk when the
    /// node holds a snapshot of its size, else its size's template, with the actor's disk or an
    /// empty one.
    async fn furnish(
        &self,
        jail: &Jail,
        shape: VmShape,
        parked: Option<Parked>,
    ) -> Result<Furnished> {
        let (disk, snapshot) = match parked {
            Some(parked) => (Some(parked.disk), parked.snapshot),
            None => (None, None),
        };
        let resumable = snapshot.filter(|snapshot| snapshot.info.shape == shape);
        let furnished = match resumable {
            Some(snapshot) => {
                jail.adopt(&snapshot.vmstate, "vmstate").await?;
                jail.adopt(&snapshot.memory, "memory").await?;
                Furnished {
                    resumed: true,
                    token: snapshot.info.token,
                }
            }
            None => {
                let template = self.templates.get(&self.config, shape).await?;
                jail.link(&template.vmstate, "vmstate").await?;
                jail.link(&template.memory, "memory").await?;
                Furnished {
                    resumed: false,
                    token: self::token(),
                }
            }
        };
        let disk = match disk {
            Some(disk) => disk,
            None => self.disks.take().await?,
        };
        jail.adopt(&disk, "slot.img").await?;
        Ok(furnished)
    }

    /// Hands the running process to the VM's entry, so a failed start or a retirement kills it.
    fn attach(
        &self,
        name: &str,
        vmm: Child,
        exit: ExitNote,
        tasks: Vec<tokio::task::JoinHandle<()>>,
        token: &str,
    ) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        let vm = state
            .vms
            .get_mut(name)
            .context("VM retired while starting")?;
        vm.vmm = Some(vmm);
        vm.oom_kills = telemetry::oom_kills(&vm.jail.cgroup());
        vm.exit = exit;
        vm.tasks = tasks;
        vm.token = token.into();
        ensure!(!vm.retiring, "VM retired while starting");
        Ok(())
    }

    /// Listens for the guest's init to say the host went idle, then suspends the VM.
    fn await_suspension(
        self: Arc<Self>,
        jail: &Jail,
        name: &str,
    ) -> Result<tokio::task::JoinHandle<()>> {
        let socket = format!("vsock_{SUSPEND_PORT}");
        let _ = std::fs::remove_file(jail.path(&socket));
        let listener = UnixListener::bind(jail.path(&socket))?;
        jail.give(&socket)?;
        let name = name.to_owned();
        Ok(tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let mut line = String::new();
                let mut reader = BufReader::new(stream.take(64));
                if reader.read_line(&mut line).await.is_ok() && line.trim() == "suspend" {
                    self.suspend(&name).await;
                }
            }
        }))
    }

    /// Pauses the VM, parks its snapshot with the actor's disk and stops it. A wake of the actor
    /// meanwhile waits, so it resumes this snapshot. A VM whose snapshot isn't parked is stopped
    /// too, with nothing kept.
    async fn suspend(&self, name: &str) {
        let Some((jail, actor, info, own_memory)) = self.begin_suspending(name) else {
            return;
        };
        let started = Instant::now();
        let parked = self
            .exclusively(
                &actor,
                self.park_snapshot(name, &actor, &jail, &info, own_memory),
            )
            .await;
        let mut state = self.state.lock().unwrap();
        let Some(vm) = state.vms.get_mut(name) else {
            return;
        };
        match parked {
            Ok(()) => {
                vm.suspended = true;
                tracing::info!(event = "firecracker_vm_suspended", vm = %name,
                    duration_ms = started.elapsed().as_secs_f64() * 1000.0);
            }
            Err(error) => {
                tracing::warn!(error = %format!("{error:#}"), vm = %name, "VM not suspended");
                vm.retiring = true;
            }
        }
        if let Some(vmm) = vm.vmm.as_mut() {
            let _ = vmm.start_kill();
        }
    }

    fn begin_suspending(&self, name: &str) -> Option<(Jail, ActorKey, SnapshotInfo, bool)> {
        let mut state = self.state.lock().unwrap();
        let vm = state.vms.get_mut(name)?;
        if vm.retiring || vm.suspending {
            return None;
        }
        vm.suspending = true;
        let info = SnapshotInfo {
            shape: vm.shape,
            token: vm.token.clone(),
        };
        Some((vm.jail.clone(), vm.actor.clone(), info, vm.own_memory))
    }

    /// The VM is killed once this returns, so its own memory file can change under it here.
    async fn park_snapshot(
        &self,
        name: &str,
        actor: &ActorKey,
        jail: &Jail,
        info: &SnapshotInfo,
        own_memory: bool,
    ) -> Result<()> {
        jail.api("PATCH", "/vm", json!({"state": "Paused"})).await?;
        // Firecracker would sync both files, which takes most of a suspend when many VMs suspend
        // at once. The changed pages are synced once laid over the memory file.
        jail.api(
            "PUT",
            "/snapshot/create",
            json!({"snapshot_type": "Diff", "snapshot_path": NEXT_VMSTATE,
                "mem_file_path": CHANGED_MEMORY, "sync_snapshot_files": false}),
        )
        .await?;
        let memory = whole_memory(name, jail, own_memory).await?;
        ensure!(!self.superseded(name, actor), "a newer VM of the actor started");
        let (disk, vmstate) = (jail.path("slot.img"), jail.path(NEXT_VMSTATE));
        self.parked
            .suspend(actor, &disk, &vmstate, &memory, info)
            .await
    }

    /// Whether another VM of `actor` took what the node held for it after `name` did.
    fn superseded(&self, name: &str, actor: &ActorKey) -> bool {
        self.state.lock().unwrap().vms.iter().any(|(other, vm)| {
            other != name && vm.actor == *actor && vm.furnished && !vm.retiring
        })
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
    /// deleted with it: the next wake restores from GCS.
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
        let exit = match vm.suspended {
            true => Exit::Suspended,
            false => classify(
                vm.retiring,
                vm.exit.reason().as_deref(),
                telemetry::oom_kills(&vm.jail.cgroup()) > vm.oom_kills,
            ),
        };
        tracing::info!(event = "firecracker_vm_exited", vm = %sandbox, exit = ?exit);
        let kept = match &exit {
            Exit::Unmounted => {
                self.exclusively(&vm.actor, async {
                    ensure!(
                        !self.superseded(&sandbox, &vm.actor),
                        "a newer VM of the actor started"
                    );
                    self.parked.park(&vm.actor, &vm.jail.path("slot.img")).await
                })
                .await
            }
            Exit::Killed(reason) => {
                self.telemetry.killed(&vm.actor, &sandbox, *reason);
                Ok(())
            }
            Exit::Suspended | Exit::Retired => Ok(()),
        };
        if let Err(error) = kept {
            tracing::warn!(error = %format!("{error:#}"), vm = %sandbox, "idle actor not kept");
        }
        self.dispose(vm).await;
    }

    async fn dispose(&self, mut vm: Vm) {
        if let Some(vmm) = vm.vmm.as_mut() {
            let _ = vmm.kill().await;
        }
        for task in vm.tasks.drain(..) {
            task.abort();
        }
        vm.jail.remove().await;
        let mut state = self.state.lock().unwrap();
        state.used_mib = state
            .used_mib
            .saturating_sub(u64::from(vm.shape.memory_mib));
        state.free_slots.push_back(vm.slot);
    }

    async fn report_usage(&self) {
        let now = Instant::now();
        let samples: Vec<(String, PathBuf, Option<f64>)> = {
            let mut state = self.state.lock().unwrap();
            state
                .vms
                .iter_mut()
                .filter(|(_, vm)| vm.vmm.is_some())
                .map(|(name, vm)| {
                    let cgroup = vm.jail.cgroup();
                    let used = telemetry::cpu_usec(&cgroup);
                    let cores = match (vm.cpu_usec, used) {
                        (Some((before, at)), Some(used)) => Some(
                            used.saturating_sub(before) as f64
                                / now.duration_since(at).as_micros().max(1) as f64,
                        ),
                        _ => None,
                    };
                    vm.cpu_usec = used.map(|used| (used, now));
                    (name.clone(), cgroup, cores)
                })
                .collect()
        };
        let measured = samples
            .iter()
            .map(|(name, cgroup, cores)| {
                (
                    Measured {
                        sandbox: name,
                        cgroup: cgroup.clone(),
                    },
                    *cores,
                )
            })
            .collect();
        if let Err(error) = self.telemetry.usage(measured).await {
            tracing::warn!(error = %format!("{error:#}"), "VM usage not reported");
        }
    }

    fn control_route(&self, slot: u32) -> String {
        format!("http://{}:{}", self.config.pod_ip, 20001 + 2 * slot)
    }

    /// A resumed VM's control route is the agent's, which forwards the resume to it.
    fn handle(&self, name: &str, slot: u32, token: String, resumed: bool) -> SpareHandle {
        let address = &self.config.pod_ip;
        let port = self
            .config
            .bind
            .rsplit_once(':')
            .map_or("7200", |(_, port)| port);
        SpareHandle {
            control_route: match resumed {
                true => format!("http://{address}:{port}/vms/{name}"),
                false => self.control_route(slot),
            },
            control_token: token,
            name: name.into(),
            resource_id: format!("{address}:{port}/{name}"),
            route: format!("http://{address}:{}", 20000 + 2 * slot),
            canonical_region: String::new(),
            node: self.config.node.clone(),
        }
    }
}

pub(super) enum CreateError {
    Exists,
    Unavailable(&'static str),
    Failed(anyhow::Error),
}

/// Tracks the pages the VM writes, so its suspension stores those alone.
pub(super) async fn load_snapshot(jail: &Jail) -> Result<()> {
    jail.api(
        "PUT",
        "/snapshot/load",
        json!({
            "snapshot_path": "vmstate",
            "mem_backend": {"backend_type": "File", "backend_path": "memory"},
            "track_dirty_pages": true,
            "resume_vm": true,
        }),
    )
    .await
}

/// The suspended VM's whole memory: the file it was restored from with the pages it changed laid
/// over. A VM restored from a template shares that file, so it gets a copy first.
async fn whole_memory(name: &str, jail: &Jail, own_memory: bool) -> Result<PathBuf> {
    let started = Instant::now();
    let memory = match own_memory {
        true => jail.path("memory"),
        false => {
            super::memory::copy(jail.path("memory"), jail.path(NEXT_MEMORY)).await?;
            jail.path(NEXT_MEMORY)
        }
    };
    let changes = jail.path(CHANGED_MEMORY);
    let changed_bytes = super::memory::apply(changes.clone(), memory.clone()).await?;
    tokio::fs::remove_file(&changes).await?;
    tracing::info!(event = "firecracker_vm_memory_merged", vm = %name, copied = !own_memory,
        changed_bytes, duration_ms = started.elapsed().as_secs_f64() * 1000.0);
    Ok(memory)
}

/// How long each step of a template VM's start took inside the guest.
#[derive(Default)]
struct GuestSteps {
    clock_ms: f64,
    mount_ms: f64,
    ready_ms: f64,
}

/// Starts a VM restored from a template: init sets the clock, re-seeds the kernel's random pool,
/// hands the spare its token and mounts the actor's disk while the spare opens its connections,
/// then replies once the host is ready.
async fn resume(jail: &Jail, token: &str, timeout: Duration, name: &str) -> Result<GuestSteps> {
    let reply = jail
        .guest(json!({
            "op": "resume",
            "realtime_ns": now_ns()?,
            "entropy": entropy()?,
            "token": token,
            "await_s": timeout.as_secs_f64(),
        }))
        .await?;
    correct_clock(jail, &reply, name).await?;
    let step = |key: &str| reply[key].as_f64().unwrap_or(f64::NAN);
    Ok(GuestSteps {
        clock_ms: step("clock_ms"),
        mount_ms: step("mount_ms"),
        ready_ms: step("ready_ms"),
    })
}

/// Wakes a VM restored from the actor's own snapshot: its host waits, suspended, for the control
/// plane's resume, and only needs the clock and fresh randomness first.
async fn wake(jail: &Jail, name: &str) -> Result<()> {
    let reply = jail
        .guest(json!({"op": "wake", "realtime_ns": now_ns()?, "entropy": entropy()?}))
        .await?;
    correct_clock(jail, &reply, name).await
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

pub(super) fn classify(retiring: bool, note: Option<&str>, host_oom: bool) -> Exit {
    if retiring {
        return Exit::Retired;
    }
    if host_oom {
        return Exit::Killed(KillReason::OutOfMemory);
    }
    match note {
        Some(note) if note.starts_with("out_of_memory") => Exit::Killed(KillReason::OutOfMemory),
        Some(note) if note.contains("unmounted") => Exit::Unmounted,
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
