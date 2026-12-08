//! One snapshot per VM shape: a VM booted at that size with the Rust host and Bun started and
//! warmed, paused at its resume gate. It holds no customer code and no secrets.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Result, bail, ensure};
use serde_json::{Value, json};
use tokio::sync::OnceCell;

use super::{
    code_disk,
    config::{AgentConfig, IoLimits, Limit},
    disks,
    jail::{IDLE_CPU_WEIGHT, Jail, Limits},
    memory::copy_sparse,
};
use crate::sandbox::firecracker::shape::VmShape;

/// The network namespace reserved for building templates; VMs use 1 and up.
pub(super) const TEMPLATE_SLOT: u32 = 0;
const BOOT_TIMEOUT: Duration = Duration::from_secs(120);
/// More than Firecracker writes of any VM's devices and vCPUs.
const MAX_STATE_BYTES: u64 = 64 << 20;

pub(super) struct Templates {
    built: Mutex<HashMap<VmShape, Arc<OnceCell<PathBuf>>>>,
    /// Builds share network namespace 0, so they run one at a time.
    building: tokio::sync::Mutex<()>,
}

pub(super) struct Template {
    pub vmstate: PathBuf,
    pub memory: PathBuf,
    /// The pages VMs restored from it wait on while starting, once one recorded them.
    pub hot: PathBuf,
}

impl Template {
    pub fn at(directory: &std::path::Path) -> Self {
        Self {
            vmstate: directory.join("vmstate"),
            memory: directory.join("memory"),
            hot: directory.join("hot"),
        }
    }

    /// Puts in `jail` what its Firecracker opens itself to restore from the snapshot: the VM's
    /// state, and the memory unless the agent serves it.
    pub async fn link(&self, config: &AgentConfig, jail: &Jail) -> Result<()> {
        jail.link(&self.vmstate, "vmstate").await?;
        if !config.guest_pages.filled_by_agent() {
            jail.link(&self.memory, "memory").await?;
        }
        Ok(())
    }
}

impl Templates {
    pub fn new() -> Self {
        Self {
            built: Mutex::default(),
            building: tokio::sync::Mutex::new(()),
        }
    }

    /// The shape's template, built the first time it is asked for.
    pub async fn get(&self, config: &AgentConfig, shape: VmShape) -> Result<Template> {
        let cell = self.built.lock().unwrap().entry(shape).or_default().clone();
        let directory = cell
            .get_or_try_init(|| async {
                let _building = self.building.lock().await;
                build(config, shape).await
            })
            .await?;
        Ok(Template::at(directory))
    }

    /// Whether the shape's template is built.
    pub fn holds(&self, shape: VmShape) -> bool {
        let built = self.built.lock().unwrap();
        built.get(&shape).is_some_and(|cell| cell.initialized())
    }

    pub fn count(&self) -> usize {
        let built = self.built.lock().unwrap();
        built.values().filter(|cell| cell.initialized()).count()
    }

    /// Held by whoever uses the network namespace templates and snapshots are built in.
    pub async fn building(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.building.lock().await
    }
}

async fn build(config: &AgentConfig, shape: VmShape) -> Result<PathBuf> {
    let started = Instant::now();
    let directory = config.templates().join(shape.key());
    if tokio::fs::try_exists(&directory).await? {
        tokio::fs::remove_dir_all(&directory).await?;
    }
    tokio::fs::create_dir_all(&directory).await?;
    let jail = Jail::create(&config.jails(), &format!("template-{}", shape.key()), 0).await?;
    let result = boot_and_snapshot(config, shape, &jail).await;
    if result.is_ok() {
        publish_snapshot(config, &jail, "", shape, &directory).await?;
    }
    jail.remove().await;
    result?;
    tracing::info!(event = "firecracker_template_built", shape = %shape.key(),
        duration_ms = started.elapsed().as_secs_f64() * 1000.0);
    Ok(directory)
}

async fn boot_and_snapshot(config: &AgentConfig, shape: VmShape, jail: &Jail) -> Result<()> {
    link_images(config, jail, &code_disk::empty(config)).await?;
    let limits = Limits {
        cpu_weight: IDLE_CPU_WEIGHT,
        cpu_millis: None,
        memory_mib: shape.memory_mib + 256,
    };
    let mut vmm = jail.spawn(&config.images, TEMPLATE_SLOT, &limits).await?;
    let exit = super::logs::relay_console(&mut vmm, &jail.id);
    let logs = super::logs::relay_host_logs(jail, exit, None)?;
    configure(jail, shape, config, &boot_args(config).await?).await?;
    let started = Instant::now();
    while jail.guest(json!({"op": "status"})).await.is_err() {
        if let Some(status) = vmm.try_wait()? {
            bail!("template VM exited with {status}");
        }
        ensure!(started.elapsed() < BOOT_TIMEOUT, "template VM did not park");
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
    logs.abort();
    Ok(())
}

/// Copies the snapshot the VM in `jail` wrote under `prefix` into `directory`, as files of the
/// agent's own that no VM can change. Every VM's Firecracker opens the state under the VM's own
/// user. The memory is the agent's alone when it serves it, as it does for huge pages; otherwise
/// each VM's Firecracker maps it too.
pub(super) async fn publish_snapshot(
    config: &AgentConfig,
    jail: &Jail,
    prefix: &str,
    shape: VmShape,
    directory: &Path,
) -> Result<()> {
    let memory_mode = match config.guest_pages.filled_by_agent() {
        true => 0o400,
        false => 0o444,
    };
    let memory_bytes = u64::from(shape.memory_mib) << 20;
    for (file, mode, max_bytes) in [
        ("vmstate", 0o444, MAX_STATE_BYTES),
        ("memory", memory_mode, memory_bytes),
    ] {
        let written = jail.path(&format!("{prefix}{file}"));
        copy_sparse(written, directory.join(file), mode, max_bytes).await?;
    }
    Ok(())
}

/// Every path is relative to the jail, so VMs restored in their own jails open their own copies,
/// and their own deployment's `code_disk`.
pub(super) async fn link_images(config: &AgentConfig, jail: &Jail, code_disk: &Path) -> Result<()> {
    let local = config.local_images();
    jail.link(&local.join("vmlinux"), "vmlinux").await?;
    jail.link(&local.join("rootfs.ext4"), "rootfs.ext4").await?;
    jail.link(code_disk, code_disk::NAME).await?;
    copy_in(jail, &local.join("slot.ext4"), "slot.img").await?;
    if config.scratch_mib > 0 {
        copy_in(jail, &local.join(disks::SCRATCH_IMAGE), disks::SCRATCH).await?;
    }
    Ok(())
}

/// Copies an empty image beside the chroot and hands the copy to the VM as `name`.
async fn copy_in(jail: &Jail, image: &Path, name: &str) -> Result<()> {
    let pending = jail.beside(&format!("{name}.pending"));
    disks::copy_image(image, &pending).await?;
    jail.adopt(&pending, name).await
}

async fn configure(
    jail: &Jail,
    shape: VmShape,
    config: &AgentConfig,
    boot_args: &str,
) -> Result<()> {
    let huge_pages = config.guest_pages.machine_setting();
    let mut requests = vec![
        (
            "/machine-config",
            json!({"vcpu_count": shape.vcpus, "mem_size_mib": shape.memory_mib, "huge_pages": huge_pages}),
        ),
        (
            "/boot-source",
            json!({"kernel_image_path": "vmlinux", "boot_args": boot_args}),
        ),
    ];
    requests.extend(drives(&config.io, config.scratch_mib > 0));
    requests.extend([
        ("/network-interfaces/eth0", network_interface(&config.io)),
        ("/vsock", json!({"guest_cid": 3, "uds_path": "vsock"})),
        ("/entropy", json!({})),
        ("/actions", json!({"action_type": "InstanceStart"})),
    ]);
    for (path, body) in requests {
        jail.api("PUT", path, body).await?;
    }
    Ok(())
}

/// The guest names the drives in this order, `/dev/vda` and up.
fn drives(io: &IoLimits, scratch: bool) -> Vec<(&'static str, Value)> {
    let mut drives = vec![
        (
            "/drives/rootfs",
            json!({"drive_id": "rootfs", "path_on_host": "rootfs.ext4", "is_root_device": true, "is_read_only": true}),
        ),
        ("/drives/slot", writable_drive("slot", "slot.img", io)),
        (
            "/drives/code",
            json!({"drive_id": "code", "path_on_host": code_disk::NAME, "is_root_device": false, "is_read_only": true}),
        ),
    ];
    if scratch {
        let scratch = writable_drive("scratch", disks::SCRATCH, io);
        drives.push(("/drives/scratch", scratch));
    }
    drives
}

/// The disks a VM writes, and so the ones limited, each with buckets of its own. The root
/// filesystem and the code are read-only images of a fixed size that the node's VMs read through
/// its page cache.
fn writable_drive(id: &str, path: &str, io: &IoLimits) -> Value {
    json!({
        "drive_id": id,
        "path_on_host": path,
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

/// Limiters are set here and nowhere else: a snapshot keeps them, with what is left in each
/// bucket, so every VM restored from one is limited from its first request.
fn rate_limiter(bytes: Limit, ops: Option<Limit>) -> Value {
    let buckets = [("bandwidth", Some(bytes)), ("ops", ops)];
    let limited = buckets
        .into_iter()
        .filter_map(|(kind, limit)| Some((kind.to_owned(), bucket(limit?)?)));
    Value::Object(limited.collect())
}

/// Refills at the limit's rate and holds a second of it. The burst is Firecracker's one-time
/// one, spent before the bucket: the VM a snapshot is taken from uses next to none of it, so
/// each VM restored has it once.
fn bucket(limit: Limit) -> Option<Value> {
    (limit.per_second > 0).then(
        || json!({"size": limit.per_second, "one_time_burst": limit.burst, "refill_time": 1000}),
    )
}

async fn boot_args(config: &AgentConfig) -> Result<String> {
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
#[path = "../../../../tests/unit/sandbox/firecracker/templates.rs"]
mod tests;
