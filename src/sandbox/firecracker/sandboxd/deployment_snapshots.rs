//! One snapshot per deployment and VM size: the size snapshot with the deployment's code
//! installed and imported by the executor, paused again before its resume gate. It is taken after
//! a deployment's first VM here, and holds no actor, no token and no secrets.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use aws_lc_rs::digest::{SHA256, digest};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use serde_json::json;

use super::{
    config::SandboxdConfig,
    jail::{Jail, Limits},
    size_snapshots::{SNAPSHOT_CELL, SizeSnapshot, SizeSnapshots, link_images},
};
use crate::{bundle::ActorBundle, sandbox::firecracker::size::VmSize};

const PREPARE_TIMEOUT: Duration = Duration::from_secs(60);

pub(super) struct DeploymentSnapshots {
    root: PathBuf,
    snapshots: Mutex<HashMap<(VmSize, String), Snapshot>>,
}

enum Snapshot {
    /// Being built, or its build failed: either way no other VM starts another.
    Unavailable,
    Built {
        directory: PathBuf,
        used: Instant,
    },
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

    pub fn get(&self, size: VmSize, key: &str) -> Option<SizeSnapshot> {
        let mut snapshots = self.snapshots.lock().unwrap();
        match snapshots.get_mut(&(size, key.to_owned()))? {
            Snapshot::Unavailable => None,
            Snapshot::Built { directory, used } => {
                *used = Instant::now();
                Some(SizeSnapshot::at(directory))
            }
        }
    }

    /// Whether the caller is the one to build the snapshot.
    pub fn claim(&self, size: VmSize, key: &str) -> bool {
        let mut snapshots = self.snapshots.lock().unwrap();
        let unclaimed = !snapshots.contains_key(&(size, key.to_owned()));
        if unclaimed {
            snapshots.insert((size, key.to_owned()), Snapshot::Unavailable);
        }
        unclaimed
    }

    pub fn directory(&self, size: VmSize, key: &str) -> PathBuf {
        self.root.join(size.key()).join(key)
    }

    pub fn built(&self, size: VmSize, key: &str) {
        let built = Snapshot::Built {
            directory: self.directory(size, key),
            used: Instant::now(),
        };
        self.snapshots
            .lock()
            .unwrap()
            .insert((size, key.to_owned()), built);
    }

    /// Deletes snapshots no VM started from for `unused`.
    pub async fn collect(&self, unused: Duration) {
        let stale: Vec<PathBuf> = {
            let mut snapshots = self.snapshots.lock().unwrap();
            let mut stale = Vec::new();
            snapshots.retain(|_, snapshot| match snapshot {
                Snapshot::Built { directory, used } if used.elapsed() > unused => {
                    stale.push(directory.clone());
                    false
                }
                _ => true,
            });
            stale
        };
        for directory in stale {
            let _ = tokio::fs::remove_dir_all(directory).await;
        }
    }
}

/// The bundle's files as a running VM's host installed them, in base64, each checked against the
/// bundle's digest: the guest that hands them over is not trusted.
pub(super) async fn read_code(
    jail: &Jail,
    bundle: &ActorBundle,
) -> Result<HashMap<String, String>> {
    let mut files = HashMap::new();
    for file in &bundle.files {
        let reply = jail.guest(json!({"op": "read", "path": file.path})).await?;
        let data = reply["data"].as_str().unwrap_or_default();
        let sha256 = URL_SAFE_NO_PAD.encode(digest(&SHA256, &STANDARD.decode(data)?));
        ensure!(
            sha256 == file.sha256,
            "installed code does not match its bundle"
        );
        files.insert(file.path.clone(), data.to_owned());
    }
    Ok(files)
}

/// Restores the size snapshot, hands the VM the code and snapshots it into `directory`.
pub(super) async fn build(
    config: &SandboxdConfig,
    size_snapshots: &SizeSnapshots,
    size: VmSize,
    bundle: &str,
    files: HashMap<String, String>,
    directory: &Path,
) -> Result<()> {
    let size_snapshot = size_snapshots.get(config, size).await?;
    let _building = size_snapshots.building().await;
    let jail = Jail::create(
        &config.jails(),
        &format!("code-{}", size.key()),
        SNAPSHOT_CELL,
    )
    .await?;
    let code = json!({"bundle": bundle, "files": files});
    let result = restore_and_snapshot(config, size, &size_snapshot, &jail, code).await;
    if result.is_ok() {
        tokio::fs::create_dir_all(directory).await?;
        for (from, to) in [("code.vmstate", "vmstate"), ("code.memory", "memory")] {
            let to = directory.join(to);
            tokio::fs::rename(jail.path(from), &to).await?;
            tokio::fs::set_permissions(&to, std::os::unix::fs::PermissionsExt::from_mode(0o444))
                .await?;
        }
    }
    jail.remove().await;
    result
}

async fn restore_and_snapshot(
    config: &SandboxdConfig,
    size: VmSize,
    size_snapshot: &SizeSnapshot,
    jail: &Jail,
    code: serde_json::Value,
) -> Result<()> {
    link_images(config, jail).await?;
    jail.link(&size_snapshot.vmstate, "vmstate").await?;
    jail.link(&size_snapshot.memory, "memory").await?;
    let limits = Limits {
        cpu_millis: None,
        memory_mib: size.memory_mib + 256,
    };
    let mut vmm = jail.spawn(&config.images, SNAPSHOT_CELL, &limits).await?;
    let exit = super::logs::relay_console(&mut vmm, &jail.id);
    let logs = super::logs::relay_host_logs(jail, exit, None)?;
    super::vms::load_snapshot(jail, config, None).await?;
    jail.guest(json!({
        "op": "prepare",
        "realtime_ns": super::vms::now_ns()?,
        "entropy": super::vms::entropy()?,
        "code": code,
        "await_s": PREPARE_TIMEOUT.as_secs_f64(),
    }))
    .await?;
    jail.api("PATCH", "/vm", json!({"state": "Paused"})).await?;
    jail.api(
        "PUT",
        "/snapshot/create",
        json!({"snapshot_type": "Full", "snapshot_path": "code.vmstate", "mem_file_path": "code.memory"}),
    )
    .await?;
    vmm.kill().await?;
    logs.abort();
    super::memory::drop_zero_pages(jail.path("code.memory")).await
}
