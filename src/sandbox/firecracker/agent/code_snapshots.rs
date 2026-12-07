//! One snapshot per deployment and VM shape: the shape's template with the deployment's code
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
    config::AgentConfig,
    jail::{Jail, Limits, publish},
    templates::{TEMPLATE_SLOT, Template, Templates, link_images},
};
use crate::{bundle::ActorBundle, sandbox::firecracker::shape::VmShape};

const PREPARE_TIMEOUT: Duration = Duration::from_secs(60);
/// A deployment whose build failed gets another one after this long.
const RETRY_AFTER: Duration = Duration::from_secs(600);
/// Each snapshot is a VM's memory, so the least recently used go once they hold this much disk.
const BUDGET_BYTES: u64 = 20 << 30;

type Snapshots = HashMap<(VmShape, String), Snapshot>;

pub(super) struct CodeSnapshots {
    root: PathBuf,
    snapshots: Mutex<Snapshots>,
}

enum Snapshot {
    /// Being built, or its build failed: either way no other VM starts another for
    /// [`RETRY_AFTER`].
    Unavailable { since: Instant },
    Built {
        directory: PathBuf,
        used: Instant,
        bytes: u64,
    },
}

impl CodeSnapshots {
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            snapshots: Mutex::default(),
        }
    }

    /// Snapshots hold the image's guest, so an agent that starts keeps none from before.
    pub async fn clear(&self) -> Result<()> {
        if tokio::fs::try_exists(&self.root).await? {
            tokio::fs::remove_dir_all(&self.root).await?;
        }
        Ok(())
    }

    pub fn get(&self, shape: VmShape, key: &str) -> Option<Template> {
        let mut snapshots = self.snapshots.lock().unwrap();
        match snapshots.get_mut(&(shape, key.to_owned()))? {
            Snapshot::Unavailable { .. } => None,
            Snapshot::Built {
                directory, used, ..
            } => {
                *used = Instant::now();
                Some(Template::at(directory))
            }
        }
    }

    /// Whether the caller is the one to build the snapshot.
    pub fn claim(&self, shape: VmShape, key: &str) -> bool {
        self.claim_at(shape, key, Instant::now())
    }

    fn claim_at(&self, shape: VmShape, key: &str, now: Instant) -> bool {
        let mut snapshots = self.snapshots.lock().unwrap();
        let unclaimed = match snapshots.get(&(shape, key.to_owned())) {
            None => true,
            Some(Snapshot::Unavailable { since }) => now.duration_since(*since) >= RETRY_AFTER,
            Some(Snapshot::Built { .. }) => false,
        };
        if unclaimed {
            let claimed = Snapshot::Unavailable { since: now };
            snapshots.insert((shape, key.to_owned()), claimed);
        }
        unclaimed
    }

    pub fn directory(&self, shape: VmShape, key: &str) -> PathBuf {
        self.root.join(shape.key()).join(key)
    }

    pub fn built(&self, shape: VmShape, key: &str) {
        let directory = self.directory(shape, key);
        let built = Snapshot::Built {
            bytes: disk_bytes(&directory),
            directory,
            used: Instant::now(),
        };
        self.snapshots
            .lock()
            .unwrap()
            .insert((shape, key.to_owned()), built);
    }

    /// Deletes snapshots no VM started from for `unused`, then the least recently used until the
    /// rest fit in [`BUDGET_BYTES`].
    pub async fn collect(&self, unused: Duration) {
        let evicted = evict(
            &mut self.snapshots.lock().unwrap(),
            Instant::now(),
            unused,
            BUDGET_BYTES,
        );
        for directory in evicted {
            let _ = tokio::fs::remove_dir_all(directory).await;
        }
    }
}

/// Forgets the built snapshots that are unused or over `budget` and returns their directories. One
/// being built is not counted and stays.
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

/// What the snapshot's files hold on disk: its memory file is sparse.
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

/// What the VM a snapshot is taken from is handed: the encoded bundle, its files in base64 by
/// path, and the memory its executor may hold while it imports them.
pub(super) struct Code<'a> {
    pub bundle: &'a str,
    pub files: HashMap<String, String>,
    pub memory_max_bytes: u64,
}

/// Restores the shape's template, hands the VM the code and snapshots it into `directory`.
pub(super) async fn build(
    config: &AgentConfig,
    templates: &Templates,
    shape: VmShape,
    code: Code<'_>,
    directory: &Path,
) -> Result<()> {
    let template = templates.get(config, shape).await?;
    let _building = templates.building().await;
    let jail = Jail::create(
        &config.jails(),
        &format!("code-{}", shape.key()),
        TEMPLATE_SLOT,
    )
    .await?;
    let result = restore_and_snapshot(config, shape, &template, &jail, code).await;
    if result.is_ok() {
        tokio::fs::create_dir_all(directory).await?;
        for (from, to) in [("code.vmstate", "vmstate"), ("code.memory", "memory")] {
            publish(jail.path(from), directory.join(to)).await?;
        }
    }
    jail.remove().await;
    result
}

async fn restore_and_snapshot(
    config: &AgentConfig,
    shape: VmShape,
    template: &Template,
    jail: &Jail,
    code: Code<'_>,
) -> Result<()> {
    link_images(config, jail).await?;
    jail.link(&template.vmstate, "vmstate").await?;
    jail.link(&template.memory, "memory").await?;
    let limits = Limits {
        cpu_millis: None,
        memory_mib: shape.memory_mib + 256,
    };
    let mut vmm = jail.spawn(&config.images, TEMPLATE_SLOT, &limits).await?;
    let exit = super::logs::relay_console(&mut vmm, &jail.id);
    let logs = super::logs::relay_host_logs(jail, exit, None)?;
    super::vms::load_snapshot(jail, config, None).await?;
    jail.guest(json!({
        "op": "prepare",
        "realtime_ns": super::vms::now_ns()?,
        "entropy": super::vms::entropy()?,
        "memory_max_bytes": code.memory_max_bytes,
        "code": {"bundle": code.bundle, "files": code.files},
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

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/code_snapshots.rs"]
mod tests;
