use std::{
    collections::HashMap,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, Instant},
};

use anyhow::Result;
use serde_json::json;
use tokio_util::task::AbortOnDropHandle;

use super::{
    code_disk,
    config::SandboxdConfig,
    jail::{Jail, Limits},
    size_snapshots::{
        Linked, SNAPSHOT_CELL, SizeSnapshot, SizeSnapshots, link_images, publish_snapshot,
    },
};
use crate::sandbox::{
    firecracker::{api::HOST_FAILED, size::VmSize},
    secrets::CustomerSecrets,
};

const PREPARE_TIMEOUT: Duration = Duration::from_secs(60);
const BUDGET_BYTES: u64 = 20 << 30;

type Snapshots = HashMap<(VmSize, String), Kept>;

pub(super) struct DeploymentSnapshots {
    root: PathBuf,
    snapshots: Mutex<Snapshots>,
}

struct Kept {
    used: Instant,
    bytes: u64,
}

impl DeploymentSnapshots {
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            snapshots: Mutex::default(),
        }
    }

    /// Snapshots hold the image's guest, so a sandboxd that starts keeps none from before.
    pub async fn clear(&self) -> Result<()> {
        if tokio::fs::try_exists(&self.root).await? {
            tokio::fs::remove_dir_all(&self.root).await?;
        }
        Ok(())
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn holds(&self, size: VmSize, key: &str) -> bool {
        let snapshots = self.snapshots.lock().unwrap();
        snapshots.contains_key(&(size, key.to_owned()))
    }

    /// Links under the lock: eviction deletes a directory only after removing its entry.
    pub fn link_into(
        &self,
        config: &SandboxdConfig,
        size: VmSize,
        key: &str,
        jail: &Jail,
    ) -> Result<Option<Linked>> {
        let mut snapshots = self.snapshots.lock().unwrap();
        let Some(kept) = snapshots.get_mut(&(size, key.to_owned())) else {
            return Ok(None);
        };
        kept.used = Instant::now();
        let directory = self.directory(size, key);
        jail.link(&directory.join(code_disk::NAME), code_disk::NAME)?;
        Ok(Some(SizeSnapshot::at(&directory).link(config, jail)?))
    }

    pub async fn keep(&self, size: VmSize, key: &str, staging: &Path) -> Result<()> {
        let kept = match self.holds(size, key) {
            true => Ok(()),
            false => self.move_in(size, key, staging).await,
        };
        let _ = tokio::fs::remove_dir_all(staging).await;
        kept
    }

    pub async fn discard(&self, size: VmSize, key: &str) {
        let removed = self
            .snapshots
            .lock()
            .unwrap()
            .remove(&(size, key.to_owned()));
        if removed.is_some() {
            let _ = tokio::fs::remove_dir_all(self.directory(size, key)).await;
        }
    }

    async fn move_in(&self, size: VmSize, key: &str, staging: &Path) -> Result<()> {
        let directory = self.directory(size, key);
        tokio::fs::create_dir_all(directory.parent().expect("a snapshot has a size")).await?;
        tokio::fs::rename(staging, &directory).await?;
        let bytes = tokio::task::spawn_blocking({
            let directory = directory.clone();
            move || disk_bytes(&directory)
        })
        .await?;
        let kept = Kept {
            used: Instant::now(),
            bytes,
        };
        self.snapshots
            .lock()
            .unwrap()
            .insert((size, key.to_owned()), kept);
        Ok(())
    }

    pub async fn collect(&self, unused: Duration) {
        let evicted = evict(
            &mut self.snapshots.lock().unwrap(),
            Instant::now(),
            unused,
            BUDGET_BYTES,
        );
        for (size, key) in evicted {
            let _ = tokio::fs::remove_dir_all(self.directory(size, &key)).await;
        }
    }

    fn directory(&self, size: VmSize, key: &str) -> PathBuf {
        self.root.join(size.key()).join(key)
    }
}

fn evict(
    snapshots: &mut Snapshots,
    now: Instant,
    unused: Duration,
    budget: u64,
) -> Vec<(VmSize, String)> {
    let mut kept: Vec<_> = snapshots
        .iter()
        .map(|(key, kept)| (kept.used, kept.bytes, key.clone()))
        .collect();
    kept.sort_by_key(|(used, ..)| std::cmp::Reverse(*used));
    let mut kept_bytes = 0;
    let mut evicted = Vec::new();
    for (used, bytes, key) in kept {
        kept_bytes += bytes;
        if now.duration_since(used) > unused || kept_bytes > budget {
            snapshots.remove(&key);
            evicted.push(key);
        }
    }
    evicted
}

fn disk_bytes(directory: &Path) -> u64 {
    let Ok(files) = std::fs::read_dir(directory) else {
        return 0;
    };
    files
        .flatten()
        .filter_map(|file| file.metadata().ok())
        .map(|file| std::os::unix::fs::MetadataExt::blocks(&file) * 512)
        .sum()
}

pub(super) async fn create_private(directory: &Path) -> Result<()> {
    tokio::fs::create_dir_all(directory).await?;
    tokio::fs::set_permissions(directory, PermissionsExt::from_mode(0o700)).await?;
    Ok(())
}

/// Only the host's own report that the import failed or drew randomness; a timeout, a lost
/// connection or a node failure is retried.
#[derive(Debug)]
pub(super) struct Unsnapshottable;

impl std::fmt::Display for Unsnapshottable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("the deployment's code cannot be snapshotted")
    }
}

pub(super) struct Code<'a> {
    pub bundle: &'a str,
    pub disk: &'a Path,
    pub secrets: &'a CustomerSecrets,
    pub memory_max_bytes: u64,
}

pub(super) async fn build(
    config: &SandboxdConfig,
    size_snapshots: &SizeSnapshots,
    size: VmSize,
    code: Code<'_>,
    directory: &Path,
) -> Result<()> {
    let size_snapshot = size_snapshots.get(config, size).await?;
    let _building = size_snapshots.building().await;
    let _memory = size_snapshots.build_memory(size)?;
    let jail = Jail::create(
        &config.jails(),
        &format!("deployment-snapshot-{}", size.key()),
        SNAPSHOT_CELL,
    )
    .await?;
    let result = restore_and_snapshot(config, size, &size_snapshot, &jail, code).await;
    if result.is_ok() {
        publish_snapshot(config, &jail, "code.", directory).await?;
    }
    jail.remove().await;
    super::jail::forget_connections(SNAPSHOT_CELL).await;
    result
}

async fn restore_and_snapshot(
    config: &SandboxdConfig,
    size: VmSize,
    size_snapshot: &SizeSnapshot,
    jail: &Jail,
    code: Code<'_>,
) -> Result<()> {
    jail.seclude().await?;
    link_images(config, jail, code.disk).await?;
    let linked = size_snapshot.link(config, jail)?;
    let limits = Limits::idle(size.memory_mib + 256);
    let mut vmm = jail.spawn(&config.images, SNAPSHOT_CELL, &limits).await?;
    let exit = super::logs::relay_console(&mut vmm, &jail.id);
    let _logs = AbortOnDropHandle::new(super::logs::relay_host_logs(jail, exit, None)?);
    super::vms::load_snapshot(jail, linked.memory, None).await?;
    jail.guest(json!({
        "op": "prepare",
        "realtime_ns": super::vms::now_ns()?,
        "entropy": super::vms::entropy()?,
        "memory_max_bytes": code.memory_max_bytes,
        "code": {"bundle": code.bundle, "secrets": code.secrets},
        "await_s": PREPARE_TIMEOUT.as_secs_f64(),
    }))
    .await
    .map_err(|error| match format!("{error:#}").contains(HOST_FAILED) {
        true => error.context(Unsnapshottable),
        false => error,
    })?;
    jail.api("PATCH", "/vm", json!({"state": "Paused"})).await?;
    jail.api(
        "PUT",
        "/snapshot/create",
        json!({"snapshot_type": "Full", "snapshot_path": "code.vmstate", "mem_file_path": "code.memory"}),
    )
    .await?;
    vmm.kill().await?;
    super::disks::dig_holes(&jail.path("code.memory")).await
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/deployment_snapshots.rs"]
mod tests;
