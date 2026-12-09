//! Per deployment and VM size: a disk image of the deployment's code, and a snapshot of the size
//! snapshot with that disk mounted and the code imported. The executor imports the code with the
//! project's secrets in its environment, as an assigned host's does, so the snapshot's memory
//! holds them: each set of secret values has its own snapshot, and only the sandboxd reads it.

use std::{
    collections::HashMap,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use aws_lc_rs::digest::{Context as Digest, SHA256, digest};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use serde_json::{Value, json};
use tokio_util::task::AbortOnDropHandle;

use super::{
    code_disk,
    config::SandboxdConfig,
    jail::{Jail, Limits},
    size_snapshots::{SNAPSHOT_CELL, SizeSnapshot, SizeSnapshots, link_images, publish_snapshot},
};
use crate::{
    bundle::ActorBundle,
    sandbox::{firecracker::size::VmSize, secrets::CustomerSecrets},
};

const PREPARE_TIMEOUT: Duration = Duration::from_secs(60);
/// Neither a bundle's key nor a digest's base64 holds it.
const SECRETS_MARK: char = '.';
const RETRY_AFTER: Duration = Duration::from_secs(600);
/// Each snapshot holds a VM's memory, so the least recently used go past this much disk.
const BUDGET_BYTES: u64 = 20 << 30;

type Snapshots = HashMap<(VmSize, String), Snapshot>;

pub(super) struct DeploymentSnapshots {
    root: PathBuf,
    /// Keeps a directory's name from saying anything about the secrets' values.
    salt: [u8; 16],
    snapshots: Mutex<Snapshots>,
}

enum Snapshot {
    /// Being built, or its build failed: no other VM starts another for [`RETRY_AFTER`].
    Unavailable { since: Instant },
    Built {
        directory: PathBuf,
        used: Instant,
        bytes: u64,
        /// The directory holds only the code's disk; when its snapshot's build last started.
        disk_only_since: Option<Instant>,
    },
}

pub(super) struct BuiltCode {
    pub disk: PathBuf,
    pub snapshot: Option<SizeSnapshot>,
}

impl DeploymentSnapshots {
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            salt: uuid::Uuid::new_v4().into_bytes(),
            snapshots: Mutex::default(),
        }
    }

    /// Projects that deploy the same files share nothing, and each set of a project's secret
    /// values has its own key.
    pub fn key(&self, project_id: &str, bundle: &ActorBundle, secrets: &CustomerSecrets) -> String {
        let code = bundle.key_in(project_id);
        if secrets.is_empty() {
            return code;
        }
        let mut hash = Digest::new(&SHA256);
        hash.update(&self.salt);
        hash.update(&secrets.to_json());
        let secrets = URL_SAFE_NO_PAD.encode(hash.finish());
        format!("{code}{SECRETS_MARK}{secrets}")
    }

    /// Snapshots hold the image's guest, so a sandboxd that starts keeps none from before.
    pub async fn clear(&self) -> Result<()> {
        if tokio::fs::try_exists(&self.root).await? {
            tokio::fs::remove_dir_all(&self.root).await?;
        }
        Ok(())
    }

    pub fn get(&self, size: VmSize, key: &str) -> Option<BuiltCode> {
        let mut snapshots = self.snapshots.lock().unwrap();
        match snapshots.get_mut(&(size, key.to_owned()))? {
            Snapshot::Unavailable { .. } => None,
            Snapshot::Built {
                directory,
                used,
                disk_only_since,
                ..
            } => {
                *used = Instant::now();
                Some(BuiltCode {
                    disk: directory.join(code_disk::NAME),
                    snapshot: disk_only_since
                        .is_none()
                        .then(|| SizeSnapshot::at(directory)),
                })
            }
        }
    }

    /// Whether the caller is the one to build what the deployment still lacks.
    pub fn claim(&self, size: VmSize, key: &str) -> bool {
        self.claim_at(size, key, Instant::now())
    }

    fn claim_at(&self, size: VmSize, key: &str, now: Instant) -> bool {
        let mut snapshots = self.snapshots.lock().unwrap();
        let claimed = match snapshots.get_mut(&(size, key.to_owned())) {
            None => {
                let claimed = Snapshot::Unavailable { since: now };
                snapshots.insert((size, key.to_owned()), claimed);
                return true;
            }
            Some(Snapshot::Unavailable { since }) => since,
            Some(Snapshot::Built {
                disk_only_since: Some(since),
                ..
            }) => since,
            Some(Snapshot::Built { .. }) => return false,
        };
        let unclaimed = now.duration_since(*claimed) >= RETRY_AFTER;
        if unclaimed {
            *claimed = now;
        }
        unclaimed
    }

    pub fn directory(&self, size: VmSize, key: &str) -> PathBuf {
        self.root.join(size.key()).join(key)
    }

    /// Deletes what the deployment's code has under other secret values, so values a project
    /// replaced leave the node. A build still running for them keeps nothing.
    pub async fn supersede(&self, size: VmSize, key: &str) {
        let superseded = superseded(&mut self.snapshots.lock().unwrap(), size, key);
        for other in superseded {
            let _ = tokio::fs::remove_dir_all(self.directory(size, &other)).await;
        }
    }

    /// Records what a build left in the directory, or deletes it when the build's claim is gone.
    pub async fn keep(&self, size: VmSize, key: &str, snapshot: bool) -> Result<()> {
        let directory = self.directory(size, key);
        let bytes = tokio::task::spawn_blocking({
            let directory = directory.clone();
            move || disk_bytes(&directory)
        })
        .await?;
        if self.built(size, key, directory, bytes, snapshot) {
            return Ok(());
        }
        let _ = tokio::fs::remove_dir_all(self.directory(size, key)).await;
        bail!("the code's build was superseded")
    }

    fn built(
        &self,
        size: VmSize,
        key: &str,
        directory: PathBuf,
        bytes: u64,
        snapshot: bool,
    ) -> bool {
        let mut snapshots = self.snapshots.lock().unwrap();
        let claimed = match snapshots.get(&(size, key.to_owned())) {
            Some(Snapshot::Unavailable { since }) => *since,
            Some(Snapshot::Built { .. }) => Instant::now(),
            None => return false,
        };
        let built = Snapshot::Built {
            directory,
            used: Instant::now(),
            bytes,
            disk_only_since: (!snapshot).then_some(claimed),
        };
        snapshots.insert((size, key.to_owned()), built);
        true
    }

    /// Also forgets builds that failed longer ago than `unused`, and what they left.
    pub async fn collect(&self, unused: Duration) {
        let now = Instant::now();
        let evicted = {
            let mut snapshots = self.snapshots.lock().unwrap();
            let failed: Vec<PathBuf> = snapshots
                .extract_if(|_, snapshot| {
                    matches!(snapshot, Snapshot::Unavailable { since } if now.duration_since(*since) > unused)
                })
                .map(|((size, key), _)| self.directory(size, &key))
                .collect();
            let mut evicted = evict(&mut snapshots, now, unused, BUDGET_BYTES);
            evicted.extend(failed);
            evicted
        };
        for directory in evicted {
            let _ = tokio::fs::remove_dir_all(directory).await;
        }
    }
}

fn superseded(snapshots: &mut Snapshots, size: VmSize, key: &str) -> Vec<String> {
    let code = code_of(key);
    snapshots
        .extract_if(|(of, other), _| *of == size && other != key && code_of(other) == code)
        .map(|((_, other), _)| other)
        .collect()
}

fn code_of(key: &str) -> &str {
    key.split_once(SECRETS_MARK).map_or(key, |(code, _)| code)
}

/// Built snapshots unused for `unused`, then the least recently used past `budget`; one being
/// built stays.
fn evict(snapshots: &mut Snapshots, now: Instant, unused: Duration, budget: u64) -> Vec<PathBuf> {
    let mut built: Vec<_> = snapshots
        .iter()
        .filter_map(|(key, snapshot)| match snapshot {
            Snapshot::Built { used, bytes, .. } => Some((*used, *bytes, key.clone())),
            Snapshot::Unavailable { .. } => None,
        })
        .collect();
    built.sort_by_key(|(used, ..)| std::cmp::Reverse(*used));
    let mut kept_bytes = 0;
    let mut evicted = Vec::new();
    for (used, bytes, key) in built {
        kept_bytes += bytes;
        if now.duration_since(used) <= unused && kept_bytes <= budget {
            continue;
        }
        if let Some(Snapshot::Built { directory, .. }) = snapshots.remove(&key) {
            evicted.push(directory);
        }
    }
    evicted
}

/// The memory file and the code's disk are sparse.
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

/// Only the sandboxd enters a deployment's directory: its snapshot's memory holds secrets.
pub(super) async fn create_private(directory: &Path) -> Result<()> {
    tokio::fs::create_dir_all(directory).await?;
    tokio::fs::set_permissions(directory, PermissionsExt::from_mode(0o700)).await?;
    Ok(())
}

/// Writes the bundle's files, as a running VM's host installed them, under `root`. Each is checked
/// against the bundle's digest: the guest that hands them over is not trusted.
pub(super) async fn read_code(jail: &Jail, bundle: &ActorBundle, root: &Path) -> Result<()> {
    for file in &bundle.files {
        crate::bundle::validate_path(&file.path)?;
        let mut reply = jail.guest(json!({"op": "read", "path": file.path})).await?;
        let Value::String(data) = reply["data"].take() else {
            bail!("guest sent no code");
        };
        let bytes = STANDARD.decode(data)?;
        ensure!(
            URL_SAFE_NO_PAD.encode(digest(&SHA256, &bytes)) == file.sha256,
            "installed code does not match its bundle"
        );
        let path = root.join(&file.path);
        tokio::fs::create_dir_all(path.parent().context("code file has no directory")?).await?;
        tokio::fs::write(path, bytes).await?;
    }
    Ok(())
}

/// What the VM a snapshot is taken from imports, and the memory its executor may hold meanwhile.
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
    size_snapshot.link(config, jail).await?;
    let limits = Limits {
        cpu_millis: None,
        memory_mib: size.memory_mib + 256,
    };
    let mut vmm = jail.spawn(&config.images, SNAPSHOT_CELL, &limits).await?;
    let exit = super::logs::relay_console(&mut vmm, &jail.id);
    let _logs = AbortOnDropHandle::new(super::logs::relay_host_logs(jail, exit, None)?);
    super::vms::load_snapshot(jail, config, &size_snapshot.memory, None).await?;
    jail.guest(json!({
        "op": "prepare",
        "realtime_ns": super::vms::now_ns()?,
        "entropy": super::vms::entropy()?,
        "memory_max_bytes": code.memory_max_bytes,
        "code": {"bundle": code.bundle, "secrets": code.secrets},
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
    super::disks::dig_holes(&jail.path("code.memory")).await
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/deployment_snapshots.rs"]
mod tests;
