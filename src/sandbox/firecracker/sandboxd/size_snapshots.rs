//! A size snapshot holds no customer code and no secrets.

use std::{
    collections::HashMap,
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
    config::{IoLimits, Limit, SandboxdConfig},
    jail::{Jail, Limits, publish},
    vms::{MemoryBudget, MemoryLease},
};
use crate::sandbox::firecracker::size::VmSize;

/// VMs use cells 1 and up.
pub(super) const SNAPSHOT_CELL: u32 = 0;
const BOOT_TIMEOUT: Duration = Duration::from_secs(120);

pub(super) struct SizeSnapshots {
    built: Mutex<HashMap<VmSize, Arc<OnceCell<PathBuf>>>>,
    /// Builds share network namespace 0, so they run one at a time.
    building: tokio::sync::Mutex<()>,
    memory: Arc<MemoryBudget>,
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
    pub fn at(directory: &std::path::Path) -> Self {
        Self {
            vmstate: directory.join("vmstate"),
            memory: directory.join("memory"),
            hot: directory.join("hot"),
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
    pub fn new(memory: Arc<MemoryBudget>) -> Self {
        Self {
            built: Mutex::default(),
            building: tokio::sync::Mutex::new(()),
            memory,
        }
    }

    pub async fn get(&self, config: &SandboxdConfig, size: VmSize) -> Result<SizeSnapshot> {
        let cell = self.built.lock().unwrap().entry(size).or_default().clone();
        let directory = cell
            .get_or_try_init(|| async {
                let _building = self.building.lock().await;
                let _memory = self.build_memory(size)?;
                build(config, size).await
            })
            .await?;
        Ok(SizeSnapshot::at(directory))
    }

    pub async fn building(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.building.lock().await
    }

    pub fn build_memory(&self, size: VmSize) -> Result<MemoryLease> {
        self.memory
            .take(size.memory_mib)
            .context("the node's VM memory is full")
    }
}

async fn build(config: &SandboxdConfig, size: VmSize) -> Result<PathBuf> {
    let started = Instant::now();
    let directory = config.size_snapshots().join(size.key());
    if tokio::fs::try_exists(&directory).await? {
        tokio::fs::remove_dir_all(&directory).await?;
    }
    tokio::fs::create_dir_all(&directory).await?;
    let jail = Jail::create(&config.jails(), &format!("size-snapshot-{}", size.key()), 0).await?;
    let result = boot_and_snapshot(config, size, &jail).await;
    if result.is_ok() {
        publish_snapshot(config, &jail, "", &directory).await?;
    }
    jail.remove().await;
    result?;
    tracing::info!(event = "firecracker_size_snapshot_built", size = %size.key(),
        duration_ms = started.elapsed().as_secs_f64() * 1000.0);
    Ok(directory)
}

async fn boot_and_snapshot(config: &SandboxdConfig, size: VmSize, jail: &Jail) -> Result<()> {
    link_images(config, jail, &code_disk::empty(config)).await?;
    let limits = Limits {
        cpu_millis: None,
        memory_mib: size.memory_mib + 256,
    };
    let mut vmm = jail.spawn(&config.images, SNAPSHOT_CELL, &limits).await?;
    let exit = super::logs::relay_console(&mut vmm, &jail.id);
    let _logs = AbortOnDropHandle::new(super::logs::relay_host_logs(jail, exit, None)?);
    configure(jail, size, config, &boot_args(config).await?).await?;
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

pub(super) async fn publish_snapshot(
    config: &SandboxdConfig,
    jail: &Jail,
    prefix: &str,
    directory: &Path,
) -> Result<()> {
    let memory_mode = if config.huge_pages { 0o400 } else { 0o444 };
    for (file, mode) in [("vmstate", 0o444), ("memory", memory_mode)] {
        let written = jail.path(&format!("{prefix}{file}"));
        publish(written, directory.join(file), mode).await?;
    }
    Ok(())
}

/// Every path is relative to the jail, so VMs restored in their own jails open their own copies.
pub(super) async fn link_images(
    config: &SandboxdConfig,
    jail: &Jail,
    code_disk: &Path,
) -> Result<()> {
    let local = config.local_images();
    jail.link(&local.join("vmlinux"), "vmlinux")?;
    jail.link(&local.join("rootfs.ext4"), "rootfs.ext4")?;
    jail.link(code_disk, code_disk::NAME)?;
    let slot = jail.path("slot.pending");
    super::disks::copy_sparse(&local.join("slot.ext4"), &slot).await?;
    jail.adopt(&slot, "slot.img").await
}

async fn configure(
    jail: &Jail,
    size: VmSize,
    config: &SandboxdConfig,
    boot_args: &str,
) -> Result<()> {
    let huge_pages = if config.huge_pages { "2M" } else { "None" };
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
        ("PUT", "/drives/slot", slot_drive(&config.io)),
        (
            "PUT",
            "/drives/code",
            json!({"drive_id": "code", "path_on_host": code_disk::NAME, "is_root_device": false, "is_read_only": true}),
        ),
        (
            "PUT",
            "/network-interfaces/eth0",
            network_interface(&config.io),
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

fn slot_drive(io: &IoLimits) -> Value {
    json!({
        "drive_id": "slot",
        "path_on_host": "slot.img",
        "is_root_device": false,
        "is_read_only": false,
        "rate_limiter": rate_limiter(io.slot_bytes, Some(io.slot_ops)),
    })
}

fn network_interface(io: &IoLimits) -> Value {
    json!({
        "iface_id": "eth0",
        "host_dev_name": "tap0",
        "guest_mac": "06:00:ac:10:00:02",
        "rx_rate_limiter": rate_limiter(io.rx_bytes, None),
        "tx_rate_limiter": rate_limiter(io.tx_bytes, None),
    })
}

/// Snapshots keep their limiters, so each restored VM is limited from its first request.
fn rate_limiter(bytes: Limit, ops: Option<Limit>) -> Value {
    let buckets = [("bandwidth", Some(bytes)), ("ops", ops)];
    let limited = buckets
        .into_iter()
        .filter_map(|(kind, limit)| Some((kind.to_owned(), bucket(limit?)?)));
    Value::Object(limited.collect())
}

fn bucket(limit: Limit) -> Option<Value> {
    (limit.per_second > 0).then(
        || json!({"size": limit.per_second, "one_time_burst": limit.burst, "refill_time": 1000}),
    )
}

async fn boot_args(config: &SandboxdConfig) -> Result<String> {
    let mut args = format!(
        "console=ttyS0 reboot=k panic=1 ro quiet init=/usr/local/bin/durable-actors \
         DURABLE_ACTORS_PROCESS_ROLE=firecracker_init ip=172.16.0.2::172.16.0.1:255.255.255.252::eth0:off \
         fc_dns={} fc_cp={}",
        config.guest.dns, config.guest.control_plane_url
    );
    if let Some(endpoint) = &config.guest.otlp_endpoint {
        args.push_str(&format!(" fc_otlp={endpoint}"));
    }
    if let Some(cache) = &config.guest.code_cache_url {
        args.push_str(&format!(" fc_code_cache={cache}"));
    }
    if let Some(extra) = &config.guest.boot_args_extra {
        args.push_str(&format!(" {extra}"));
    }
    Ok(args)
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/size_snapshots.rs"]
mod tests;
