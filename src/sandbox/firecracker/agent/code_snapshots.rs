//! What the node keeps per deployment and VM shape: a disk image of the deployment's code, and a
//! snapshot of the shape's template with that disk mounted and the code imported by the executor,
//! paused again before its resume gate. Both are made after a deployment's first VM here, and hold
//! no actor and no token. A deployment whose snapshot cannot be taken keeps the disk.
//!
//! The executor imports the code with the project's secrets in its environment, as an assigned
//! host's executor does, so the snapshot's memory holds them. The secrets' values are part of
//! what names a deployment's disk and snapshot: a VM starts from a snapshot built with the
//! secrets its host is assigned, and a build for other values deletes what the earlier ones
//! built. The agent alone can enter a snapshot's directory and the jail it is built in, and
//! alone reads the memory file when it serves the memory to VMs itself.

use std::{
    collections::HashMap,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, Instant},
};

use anyhow::{Result, bail, ensure};
use aws_lc_rs::digest::{Context as Digest, SHA256, digest};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use serde_json::json;

use super::{
    code_disk,
    config::{AgentConfig, CodeQuota},
    jail::{IDLE_CPU_WEIGHT, Jail, Limits},
    templates::{TEMPLATE_SLOT, Template, Templates, link_images, publish_snapshot},
};
use crate::{
    bundle::ActorBundle,
    sandbox::{firecracker::shape::VmShape, secrets::CustomerSecrets},
};

const PREPARE_TIMEOUT: Duration = Duration::from_secs(60);
/// Follows a key's project and bundle when secrets name it too; the encoding of neither part
/// uses it.
const SECRETS_MARK: char = '.';
/// A deployment whose build failed gets another one after this long, and twice as long after
/// each further failure.
const RETRY_AFTER: Duration = Duration::from_secs(60);
/// A deployment whose build failed this often gets no other until the node forgets the failures.
const MAX_FAILURES: u32 = 6;
/// What a failure says when another build of the same code would end the same way.
const UNRETRIED: [&str; 2] = ["drew randomness", "does not fit a code disk"];

type Snapshots = HashMap<(VmShape, String), Entry>;

pub(super) struct CodeSnapshots {
    root: PathBuf,
    /// Any directory of the disk the snapshots share with jails and parked databases.
    volume: PathBuf,
    quota: CodeQuota,
    /// Drawn as the agent starts and hashed with each set of secrets, so the name of a directory
    /// says nothing about the values.
    salt: [u8; 16],
    snapshots: Mutex<Snapshots>,
}

struct Entry {
    project: String,
    state: Snapshot,
}

enum Snapshot {
    /// Being built, or its build failed.
    Unavailable(Claim),
    Built {
        directory: PathBuf,
        used: Instant,
        bytes: u64,
        /// The snapshot's build, while the directory holds the code's disk alone.
        disk_only: Option<Claim>,
    },
}

/// The build of what a deployment still lacks: running, or failed and waiting for its next try.
#[derive(Clone, Copy)]
struct Claim {
    /// When the build started, or failed.
    since: Instant,
    building: bool,
    failures: u32,
}

impl Claim {
    fn starting(now: Instant) -> Self {
        Self {
            since: now,
            building: true,
            failures: 0,
        }
    }

    /// Whether a failed build's wait is over.
    fn due(&self, now: Instant) -> bool {
        let wait = RETRY_AFTER * 2u32.pow(self.failures.saturating_sub(1));
        !self.building && self.failures < MAX_FAILURES && now.duration_since(self.since) >= wait
    }
}

impl Entry {
    fn claim(&mut self) -> Option<&mut Claim> {
        match &mut self.state {
            Snapshot::Unavailable(claim) => Some(claim),
            Snapshot::Built { disk_only, .. } => disk_only.as_mut(),
        }
    }

    fn building(&self) -> bool {
        match &self.state {
            Snapshot::Unavailable(claim) => claim.building,
            Snapshot::Built { disk_only, .. } => disk_only.is_some_and(|claim| claim.building),
        }
    }
}

/// What a deployment's VM starts with.
pub(super) struct BuiltCode {
    pub disk: PathBuf,
    /// The snapshot with the code imported, unless only the disk is built.
    pub snapshot: Option<Template>,
}

impl CodeSnapshots {
    pub fn new(root: PathBuf, volume: PathBuf, quota: CodeQuota) -> Self {
        Self {
            root,
            volume,
            quota,
            salt: uuid::Uuid::new_v4().into_bytes(),
            snapshots: Mutex::default(),
        }
    }

    /// Names what is kept for a VM's code: its project and bundle, and for a project with
    /// secrets a SHA-256 digest of their names and values in name order, so each set of values
    /// has its own.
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

    /// Snapshots hold the image's guest, so an agent that starts keeps none from before.
    pub async fn clear(&self) -> Result<()> {
        if tokio::fs::try_exists(&self.root).await? {
            tokio::fs::remove_dir_all(&self.root).await?;
        }
        Ok(())
    }

    pub fn get(&self, shape: VmShape, key: &str) -> Option<BuiltCode> {
        let mut snapshots = self.snapshots.lock().unwrap();
        match &mut snapshots.get_mut(&(shape, key.to_owned()))?.state {
            Snapshot::Unavailable(_) => None,
            Snapshot::Built {
                directory,
                used,
                disk_only,
                ..
            } => {
                *used = Instant::now();
                Some(BuiltCode {
                    disk: directory.join(code_disk::NAME),
                    snapshot: disk_only.is_none().then(|| Template::at(directory)),
                })
            }
        }
    }

    /// Whether the caller is the one to build what the deployment still lacks. Nobody is while
    /// the disk is short of free space or `project` has its share of builds.
    pub fn claim(&self, shape: VmShape, key: &str, project: &str) -> bool {
        let disk_short = free_share(&self.volume) < self.quota.min_free_disk_share;
        self.claim_at(shape, key, project, Instant::now(), disk_short)
    }

    fn claim_at(
        &self,
        shape: VmShape,
        key: &str,
        project: &str,
        now: Instant,
        disk_short: bool,
    ) -> bool {
        let mut snapshots = self.snapshots.lock().unwrap();
        let id = (shape, key.to_owned());
        let claim = match snapshots.get_mut(&id) {
            Some(entry) => match entry.claim() {
                Some(claim) if claim.due(now) => Some(*claim),
                _ => return false,
            },
            None => None,
        };
        if let Some(reason) = self.refusal(&snapshots, project, disk_short) {
            tracing::info!(event = "firecracker_code_build_refused", reason, project_id = %project,
                shape = %shape.key());
            return false;
        }
        let claim = Claim {
            since: now,
            building: true,
            failures: claim.map_or(0, |claim| claim.failures),
        };
        match snapshots.get_mut(&id).and_then(Entry::claim) {
            Some(failed) => *failed = claim,
            None => {
                let state = Snapshot::Unavailable(claim);
                let project = project.to_owned();
                snapshots.insert(id, Entry { project, state });
            }
        }
        true
    }

    /// Why no build starts for `project` now, if none does.
    fn refusal(
        &self,
        snapshots: &Snapshots,
        project: &str,
        disk_short: bool,
    ) -> Option<&'static str> {
        let building = snapshots
            .values()
            .filter(|entry| entry.project == project && entry.building())
            .count();
        match (disk_short, building >= self.quota.builds_per_project) {
            (true, _) => Some("disk_short"),
            (false, true) => Some("project_builds"),
            (false, false) => None,
        }
    }

    /// Ends a build that failed: its deployment gets another after a wait that doubles with each
    /// failure, or none when `error` says the code itself cannot be built.
    pub fn failed(&self, shape: VmShape, key: &str, error: &anyhow::Error) {
        self.failed_at(shape, key, retried(&format!("{error:#}")), Instant::now());
    }

    fn failed_at(&self, shape: VmShape, key: &str, retried: bool, now: Instant) {
        let mut snapshots = self.snapshots.lock().unwrap();
        let Some(claim) = snapshots
            .get_mut(&(shape, key.to_owned()))
            .and_then(Entry::claim)
        else {
            return;
        };
        *claim = Claim {
            since: now,
            building: false,
            failures: match retried {
                true => claim.failures + 1,
                false => MAX_FAILURES,
            },
        };
    }

    pub fn directory(&self, shape: VmShape, key: &str) -> PathBuf {
        self.root.join(shape.key()).join(key)
    }

    /// Forgets and deletes what the deployment's code has under other secrets than `key`'s, so
    /// the values a project replaced leave the node's disk. A build still running for them keeps
    /// nothing.
    pub async fn supersede(&self, shape: VmShape, key: &str) {
        let superseded = superseded(&mut self.snapshots.lock().unwrap(), shape, key);
        for other in superseded {
            let _ = tokio::fs::remove_dir_all(self.directory(shape, &other)).await;
        }
    }

    /// Records what a build left in the directory, or deletes it when the build's claim is gone.
    pub async fn keep(&self, shape: VmShape, key: &str, snapshot: bool) -> Result<()> {
        if self.built(shape, key, snapshot) {
            return Ok(());
        }
        let _ = tokio::fs::remove_dir_all(self.directory(shape, key)).await;
        bail!("the code's build was superseded")
    }

    /// Records what the directory holds: the code's disk, and with `snapshot` the VM snapshot
    /// too. Until then the build keeps its claim; returns whether it still had one.
    fn built(&self, shape: VmShape, key: &str, snapshot: bool) -> bool {
        let directory = self.directory(shape, key);
        let mut snapshots = self.snapshots.lock().unwrap();
        let Some(entry) = snapshots.get_mut(&(shape, key.to_owned())) else {
            return false;
        };
        let claim = entry
            .claim()
            .map_or_else(|| Claim::starting(Instant::now()), |claim| *claim);
        entry.state = Snapshot::Built {
            bytes: disk_bytes(&directory),
            directory,
            used: Instant::now(),
            disk_only: (!snapshot).then_some(claim),
        };
        true
    }

    /// Deletes snapshots no VM started from for `unused`, then the least recently used until the
    /// rest fit in the quota, and forgets the failures that old.
    pub async fn collect(&self, unused: Duration) {
        let evicted = evict(
            &mut self.snapshots.lock().unwrap(),
            Instant::now(),
            unused,
            &self.quota,
        );
        for directory in evicted {
            let _ = tokio::fs::remove_dir_all(directory).await;
        }
    }
}

/// Forgets what `key`'s project and bundle have in `shape` under other secrets, built or being
/// built, and returns their keys.
fn superseded(snapshots: &mut Snapshots, shape: VmShape, key: &str) -> Vec<String> {
    let code = code_of(key);
    snapshots
        .extract_if(|(of, other), _| *of == shape && other != key && code_of(other) == code)
        .map(|((_, other), _)| other)
        .collect()
}

/// The part of a key that names its project and bundle.
fn code_of(key: &str) -> &str {
    key.split_once(SECRETS_MARK).map_or(key, |(code, _)| code)
}

/// Whether a build that failed with `error` is worth another try.
fn retried(error: &str) -> bool {
    !UNRETRIED.iter().any(|unretried| error.contains(unretried))
}

/// Forgets the built snapshots that are unused, over the quota's budget or more than it keeps for
/// their project, and returns their directories. One being built is not counted and stays. A
/// failed build is forgotten once `unused` passed, so its deployment gets new tries.
fn evict(
    snapshots: &mut Snapshots,
    now: Instant,
    unused: Duration,
    quota: &CodeQuota,
) -> Vec<PathBuf> {
    snapshots.retain(|_, entry| match entry.state {
        Snapshot::Unavailable(claim) => claim.building || now.duration_since(claim.since) <= unused,
        Snapshot::Built { .. } => true,
    });
    let mut built: Vec<_> = snapshots
        .iter()
        .filter(|(_, entry)| !entry.building())
        .filter_map(|(key, entry)| match entry.state {
            Snapshot::Built { used, bytes, .. } => Some((used, bytes, key.clone())),
            Snapshot::Unavailable(_) => None,
        })
        .collect();
    built.sort_by_key(|(used, ..)| std::cmp::Reverse(*used));
    let mut kept_bytes = 0;
    let mut kept_of = HashMap::<String, usize>::new();
    let mut evicted = Vec::new();
    for (used, bytes, key) in built {
        kept_bytes += bytes;
        let kept = kept_of.entry(snapshots[&key].project.clone()).or_default();
        *kept += 1;
        let fits = kept_bytes <= quota.budget_bytes && *kept <= quota.kept_per_project;
        if now.duration_since(used) <= unused && fits {
            continue;
        }
        if let Some(Snapshot::Built { directory, .. }) = snapshots.remove(&key).map(|e| e.state) {
            evicted.push(directory);
        }
    }
    evicted
}

/// The share of the disk under `volume` that is free, or all of it when it cannot be read.
pub(super) fn free_share(volume: &Path) -> f64 {
    match nix::sys::statvfs::statvfs(volume) {
        Ok(disk) if disk.blocks() > 0 => disk.blocks_available() as f64 / disk.blocks() as f64,
        _ => 1.0,
    }
}

/// What the directory's files hold on disk: the memory file and the code's disk are sparse.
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

/// The bundle's files as a running VM's host installed them, each checked against the bundle's
/// digest: the guest that hands them over is not trusted.
pub(super) async fn read_code(
    jail: &Jail,
    bundle: &ActorBundle,
) -> Result<HashMap<String, Vec<u8>>> {
    let mut files = HashMap::new();
    for file in &bundle.files {
        let reply = jail.guest(json!({"op": "read", "path": file.path})).await?;
        let data = STANDARD.decode(reply["data"].as_str().unwrap_or_default())?;
        ensure!(
            URL_SAFE_NO_PAD.encode(digest(&SHA256, &data)) == file.sha256,
            "installed code does not match its bundle"
        );
        files.insert(file.path.clone(), data);
    }
    Ok(files)
}

/// What the VM a snapshot is taken from is handed: the encoded bundle, the disk that holds its
/// files, the project's secrets its executor imports them with, and the memory the executor may
/// hold meanwhile.
pub(super) struct Code<'a> {
    pub bundle: &'a str,
    pub disk: &'a Path,
    pub secrets: &'a CustomerSecrets,
    pub memory_max_bytes: u64,
}

/// Restores the shape's template with the code's disk attached, has the VM import the code and
/// snapshots it into `directory`.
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
        create_private(directory).await?;
        publish_snapshot(config, &jail, "code.", shape, directory).await?;
    }
    jail.remove().await;
    // The next deployment built in this namespace gets none of this one's packets.
    let _ = super::jail::forget_connections(TEMPLATE_SLOT).await;
    result
}

/// Leaves `directory` to the agent alone before a snapshot goes in it.
async fn create_private(directory: &Path) -> Result<()> {
    tokio::fs::create_dir_all(directory).await?;
    tokio::fs::set_permissions(directory, PermissionsExt::from_mode(0o700)).await?;
    Ok(())
}

async fn restore_and_snapshot(
    config: &AgentConfig,
    shape: VmShape,
    template: &Template,
    jail: &Jail,
    code: Code<'_>,
) -> Result<()> {
    jail.seclude().await?;
    link_images(config, jail, code.disk).await?;
    template.link(config, jail).await?;
    let limits = Limits {
        cpu_weight: IDLE_CPU_WEIGHT,
        cpu_millis: None,
        memory_mib: shape.memory_mib + 256,
    };
    let mut vmm = jail.spawn(&config.images, TEMPLATE_SLOT, &limits).await?;
    let exit = super::logs::relay_console(&mut vmm, &jail.id);
    let logs = super::logs::relay_host_logs(jail, exit, None)?;
    let held = Default::default();
    super::vms::load_snapshot(jail, config, &template.memory, None, held).await?;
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
    logs.abort();
    Ok(())
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/code_snapshots.rs"]
mod tests;
