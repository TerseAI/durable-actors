//! A size snapshot holds no customer code and no secrets.

use std::{
    collections::{HashMap, HashSet},
    fs::File,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use tokio::sync::OnceCell;
use tokio_util::task::AbortOnDropHandle;

use super::{
    code_disk,
    config::SandboxdConfig,
    disks::{SCRATCH, SCRATCH_IMAGE, SLOT_IMAGE},
    jail::{Jail, Limits, publish},
    snapshot_store::SnapshotStore,
    vms::{Budget, Lease},
};
use crate::sandbox::firecracker::size::VmSize;

/// VMs use cells 1 and up.
const SNAPSHOT_CELL: u32 = 0;
const BOOT_TIMEOUT: Duration = Duration::from_secs(120);
const MIB: u64 = 1 << 20;
const GUEST_GATEWAY: &str = "172.16.0.1";
/// Sizes kept on disk besides the pinned ones; the least recently used goes first.
const CACHED_SIZES: usize = 16;

pub(super) struct SizeSnapshots {
    cache: Mutex<Cache>,
    /// Builds share network namespace 0, so they run one at a time.
    building: tokio::sync::Mutex<()>,
    memory: Arc<Budget>,
    store: Option<SnapshotStore>,
}

pub(super) struct SizeSnapshot {
    pub vmstate: PathBuf,
    pub memory: PathBuf,
    pub hot: PathBuf,
}

pub(super) struct Linked {
    pub memory: Option<File>,
    pub hot: PathBuf,
}

impl SizeSnapshot {
    fn at(directory: &std::path::Path) -> Self {
        Self {
            vmstate: directory.join("vmstate"),
            memory: directory.join("memory"),
            // Named anew when what a restore records changes, so nodes record again.
            hot: directory.join("hot.v2"),
        }
    }

    pub fn link(&self, config: &SandboxdConfig, jail: &Jail) -> Result<Linked> {
        jail.link(&self.vmstate, "vmstate")?;
        let memory = match config.huge_pages {
            true => Some(File::open(&self.memory)?),
            false => {
                jail.link(&self.memory, "memory")?;
                None
            }
        };
        Ok(Linked {
            memory,
            hot: self.hot.clone(),
        })
    }
}

impl SizeSnapshots {
    pub fn new(memory: Arc<Budget>, store: Option<SnapshotStore>, pinned: HashSet<VmSize>) -> Self {
        Self {
            cache: Mutex::new(Cache::new(pinned)),
            building: tokio::sync::Mutex::new(()),
            memory,
            store,
        }
    }

    /// Links under the cache lock, so eviction cannot remove the snapshot in between.
    pub async fn link(&self, config: &SandboxdConfig, size: VmSize, jail: &Jail) -> Result<Linked> {
        loop {
            let cell = self.obtained(config, size, false).await?;
            let cache = self.cache.lock().unwrap();
            if let Some(directory) = cache.current(size, &cell) {
                return SizeSnapshot::at(directory).link(config, jail);
            }
        }
    }

    pub async fn get(&self, config: &SandboxdConfig, size: VmSize) -> Result<()> {
        self.obtained(config, size, false).await.map(drop)
    }

    pub async fn prepare(&self, config: &SandboxdConfig, size: VmSize) -> Result<()> {
        self.obtained(config, size, true).await.map(drop)
    }

    async fn obtained(
        &self,
        config: &SandboxdConfig,
        size: VmSize,
        ahead: bool,
    ) -> Result<Arc<OnceCell<PathBuf>>> {
        let cell = self.cache.lock().unwrap().used(size);
        if !cell.initialized() {
            cell.get_or_try_init(|| self.obtain(config, size, ahead))
                .await?;
            let evicted = self.cache.lock().unwrap().evict(CACHED_SIZES);
            tokio::spawn(remove_evicted(evicted));
        }
        Ok(cell)
    }

    /// Shares the hot pages a restore of `size` recorded, so other nodes skip recording them.
    pub async fn share_hot(
        self: Arc<Self>,
        size: VmSize,
        hot: PathBuf,
        recorded: tokio::sync::oneshot::Receiver<()>,
    ) {
        let Some(store) = &self.store else {
            return;
        };
        if recorded.await.is_err() {
            return;
        }
        if let Err(error) = store.publish_hot(size, &hot).await {
            tracing::warn!(event = "firecracker_hot_pages_upload_failed", size = %size.key(),
                error = %format!("{error:#}"), "hot pages not shared");
        }
    }

    async fn obtain(&self, config: &SandboxdConfig, size: VmSize, ahead: bool) -> Result<PathBuf> {
        let directory = config.size_snapshots().join(size.key());
        if let Some(store) = &self.store
            && download(store, config, size, &directory).await
        {
            if let Err(error) = store
                .fetch_hot(size, &SizeSnapshot::at(&directory).hot)
                .await
            {
                tracing::warn!(event = "firecracker_hot_pages_download_failed",
                    size = %size.key(), error = %format!("{error:#}"), "recording hot pages here");
            }
            return Ok(directory);
        }
        let directory = {
            let _building = self.building.lock().await;
            let _memory = self.build_memory(size)?;
            build(config, size, ahead).await?
        };
        if let Some(store) = self.store.clone() {
            tokio::spawn(upload(store, size, directory.clone()));
        }
        Ok(directory)
    }

    fn build_memory(&self, size: VmSize) -> Result<Lease> {
        self.memory
            .take(u64::from(size.memory_mib))
            .ok_or_else(|| MemoryFull.into())
    }
}

/// Size snapshot directories by size, with when each size was last used.
struct Cache {
    sizes: HashMap<VmSize, (Arc<OnceCell<PathBuf>>, u64)>,
    pinned: HashSet<VmSize>,
    clock: u64,
}

impl Cache {
    fn new(pinned: HashSet<VmSize>) -> Self {
        Self {
            sizes: HashMap::new(),
            pinned,
            clock: 0,
        }
    }

    fn used(&mut self, size: VmSize) -> Arc<OnceCell<PathBuf>> {
        self.clock += 1;
        let (cell, used) = self.sizes.entry(size).or_default();
        *used = self.clock;
        cell.clone()
    }

    fn current(&self, size: VmSize, cell: &Arc<OnceCell<PathBuf>>) -> Option<&PathBuf> {
        let (current, _) = self.sizes.get(&size)?;
        Arc::ptr_eq(current, cell).then(|| current.get()).flatten()
    }

    /// Moves evicted directories aside, so a size obtained again gets a fresh directory.
    fn evict(&mut self, capacity: usize) -> Vec<PathBuf> {
        let mut evictable: Vec<_> = self
            .sizes
            .iter()
            .filter(|(size, (cell, _))| !self.pinned.contains(size) && cell.initialized())
            .map(|(size, (_, used))| (*used, *size))
            .collect();
        evictable.sort_unstable_by_key(|(used, _)| *used);
        let excess = evictable.len().saturating_sub(capacity);
        evictable
            .into_iter()
            .take(excess)
            .filter_map(|(_, size)| {
                let (cell, _) = self.sizes.remove(&size)?;
                let directory = cell.get()?;
                let evicted = directory.with_extension(format!("evicted-{}", self.clock));
                std::fs::rename(directory, &evicted).ok()?;
                Some(evicted)
            })
            .collect()
    }
}

async fn remove_evicted(directories: Vec<PathBuf>) {
    for directory in directories {
        if let Err(error) = tokio::fs::remove_dir_all(&directory).await {
            tracing::warn!(event = "firecracker_size_snapshot_not_removed",
                directory = %directory.display(), %error, "evicted size snapshot left on disk");
        }
    }
}

#[derive(Debug)]
pub(super) struct MemoryFull;

impl std::fmt::Display for MemoryFull {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the node's VM memory is full")
    }
}

impl std::error::Error for MemoryFull {}

async fn download(
    store: &SnapshotStore,
    config: &SandboxdConfig,
    size: VmSize,
    directory: &Path,
) -> bool {
    let started = Instant::now();
    match store.fetch(size, directory, memory_mode(config)).await {
        Ok(found) => {
            if found {
                tracing::info!(event = "firecracker_size_snapshot_downloaded", size = %size.key(),
                    duration_ms = started.elapsed().as_secs_f64() * 1000.0);
            }
            found
        }
        Err(error) => {
            tracing::warn!(event = "firecracker_size_snapshot_download_failed", size = %size.key(),
                error = %format!("{error:#}"), "building the size snapshot instead");
            false
        }
    }
}

async fn upload(store: SnapshotStore, size: VmSize, directory: PathBuf) {
    let started = Instant::now();
    match store.publish(size, directory).await {
        Ok(()) => tracing::info!(event = "firecracker_size_snapshot_uploaded", size = %size.key(),
            duration_ms = started.elapsed().as_secs_f64() * 1000.0),
        Err(error) => tracing::warn!(event = "firecracker_size_snapshot_upload_failed",
            size = %size.key(), error = %format!("{error:#}"), "size snapshot not shared"),
    }
}

async fn build(config: &SandboxdConfig, size: VmSize, ahead: bool) -> Result<PathBuf> {
    let started = Instant::now();
    let directory = config.size_snapshots().join(size.key());
    if tokio::fs::try_exists(&directory).await? {
        tokio::fs::remove_dir_all(&directory).await?;
    }
    tokio::fs::create_dir_all(&directory).await?;
    let jail = Jail::create(
        &config.jails(),
        &format!("size-snapshot-{}", size.key()),
        SNAPSHOT_CELL,
    )
    .await?;
    let result = boot_and_snapshot(config, size, &jail, ahead).await;
    if result.is_ok() {
        publish_snapshot(config, &jail, &directory).await?;
    }
    jail.remove().await;
    result?;
    tracing::info!(event = "firecracker_size_snapshot_built", size = %size.key(),
        duration_ms = started.elapsed().as_secs_f64() * 1000.0);
    Ok(directory)
}

async fn boot_and_snapshot(
    config: &SandboxdConfig,
    size: VmSize,
    jail: &Jail,
    ahead: bool,
) -> Result<()> {
    link_images(config, jail).await?;
    let limits = match ahead {
        true => Limits::idle(size.memory_mib + 256),
        false => Limits::build(size.memory_mib + 256),
    };
    let mut vmm = jail.spawn(&config.images, SNAPSHOT_CELL, &limits).await?;
    let exit = super::logs::relay_console(&mut vmm, &jail.id);
    let _logs = AbortOnDropHandle::new(super::logs::relay_host_logs(jail, exit, None)?);
    configure(jail, size, config.huge_pages, &boot_args(config).await?).await?;
    let started = Instant::now();
    while jail.guest(json!({"op": "status"})).await.is_err() {
        if let Some(status) = vmm.try_wait()? {
            bail!("size_snapshot VM exited with {status}");
        }
        ensure!(
            started.elapsed() < BOOT_TIMEOUT,
            "size_snapshot VM did not park"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    jail.api("PATCH", "/vm", json!({"state": "Paused"})).await?;
    jail.api(
        "PUT",
        "/snapshot/create",
        json!({"snapshot_type": "Full", "snapshot_path": "vmstate", "mem_file_path": "memory"}),
    )
    .await?;
    vmm.kill().await?;
    super::disks::dig_holes(&jail.path("memory")).await
}

async fn publish_snapshot(config: &SandboxdConfig, jail: &Jail, directory: &Path) -> Result<()> {
    for (file, mode) in [("vmstate", 0o444), ("memory", memory_mode(config))] {
        publish(jail.path(file), directory.join(file), mode).await?;
    }
    Ok(())
}

fn memory_mode(config: &SandboxdConfig) -> u32 {
    if config.huge_pages { 0o400 } else { 0o444 }
}

/// Every path is relative to the jail, so VMs restored in their own jails open their own copies.
async fn link_images(config: &SandboxdConfig, jail: &Jail) -> Result<()> {
    let local = config.local_images();
    jail.link(&local.join("vmlinux"), "vmlinux")?;
    jail.link(&local.join("rootfs.ext4"), "rootfs.ext4")?;
    jail.link(&code_disk::empty(config), code_disk::NAME)?;
    for (image, name) in [(SLOT_IMAGE, "slot.img"), (SCRATCH_IMAGE, SCRATCH)] {
        let pending = jail.path(&format!("{name}.pending"));
        super::disks::copy_sparse(&local.join(image), &pending).await?;
        jail.adopt(&pending, name).await?;
    }
    Ok(())
}

/// Snapshots keep their rate limiters, so each restored VM is limited from its first request.
async fn configure(jail: &Jail, size: VmSize, huge_pages: bool, boot_args: &str) -> Result<()> {
    let huge_pages = if huge_pages { "2M" } else { "None" };
    for (method, path, body) in [
        (
            "PUT",
            "/machine-config",
            json!({"vcpu_count": size.vcpus, "mem_size_mib": size.memory_mib, "huge_pages": huge_pages}),
        ),
        (
            "PUT",
            "/boot-source",
            json!({"kernel_image_path": "vmlinux", "boot_args": boot_args}),
        ),
        (
            "PUT",
            "/drives/rootfs",
            json!({"drive_id": "rootfs", "path_on_host": "rootfs.ext4", "is_root_device": true, "is_read_only": true}),
        ),
        ("PUT", "/drives/slot", disk_drive("slot", "slot.img")),
        (
            "PUT",
            "/drives/code",
            json!({"drive_id": "code", "path_on_host": code_disk::NAME, "is_root_device": false, "is_read_only": true}),
        ),
        ("PUT", "/drives/scratch", disk_drive("scratch", SCRATCH)),
        (
            "PUT",
            "/network-interfaces/eth0",
            json!({
                "iface_id": "eth0",
                "host_dev_name": "tap0",
                "guest_mac": "06:00:ac:10:00:02",
                "rx_rate_limiter": {
                    "bandwidth": {"size": 128 * MIB, "one_time_burst": 4096 * MIB, "refill_time": 1000},
                },
                "tx_rate_limiter": {
                    "bandwidth": {"size": 64 * MIB, "one_time_burst": 256 * MIB, "refill_time": 1000},
                },
            }),
        ),
        (
            "PUT",
            "/vsock",
            json!({"guest_cid": 3, "uds_path": "vsock"}),
        ),
        ("PUT", "/entropy", json!({})),
        ("PUT", "/actions", json!({"action_type": "InstanceStart"})),
    ] {
        jail.api(method, path, body).await?;
    }
    Ok(())
}

fn disk_drive(id: &str, path: &str) -> Value {
    json!({
        "drive_id": id,
        "path_on_host": path,
        "is_root_device": false,
        "is_read_only": false,
        "rate_limiter": {
            "bandwidth": {"size": 128 * MIB, "one_time_burst": 4096 * MIB, "refill_time": 1000},
            "ops": {"size": 32_000, "one_time_burst": 1_000_000, "refill_time": 1000},
        },
    })
}
pub(super) async fn boot_args(config: &SandboxdConfig) -> Result<String> {
    let mut args = format!(
        "console=ttyS0 reboot=k panic=1 ro quiet init=/usr/local/bin/durable-actors \
         DURABLE_ACTORS_PROCESS_ROLE=firecracker_init ip=172.16.0.2::172.16.0.1:255.255.255.252::eth0:off \
         sysctl.fs.protected_symlinks=1 sysctl.fs.protected_hardlinks=1 \
         sysctl.fs.protected_regular=2 fc_dns={} fc_cp={}",
        config.guest.dns, config.guest.control_plane_url
    );
    if let Some(endpoint) = &config.guest.otlp_endpoint {
        args.push_str(&format!(" fc_otlp={endpoint}"));
    }
    if let Some(cache) = &config.guest.code_cache_url {
        args.push_str(&format!(" fc_code_cache={}", guest_code_cache(cache)?));
    }
    if let Some(extra) = &config.guest.boot_args_extra {
        args.push_str(&format!(" {extra}"));
    }
    Ok(args)
}

/// netns.sh forwards the guest's gateway to the node's code cache, so a snapshot names no node.
fn guest_code_cache(url: &str) -> Result<String> {
    let mut url = reqwest::Url::parse(url).context("SANDBOXD_CODE_CACHE_URL is invalid")?;
    ensure!(url.port().is_some(), "SANDBOXD_CODE_CACHE_URL needs a port");
    url.set_host(Some(GUEST_GATEWAY))?;
    Ok(url.to_string())
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/size_snapshots.rs"]
mod tests;
