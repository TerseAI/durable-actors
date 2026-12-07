//! Idle actors kept on the node's local SSD, one directory each: the actor's database disk and,
//! when its VM suspended, the VM's memory and device state. Restoring that snapshot resumes the
//! actor where it went idle. All of it is a cache: the host reuses it only when the actor's claim,
//! code and environment still match, and GCS holds the truth, so evicting one costs a slower wake
//! and nothing else.

use std::{
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

use anyhow::Result;
use serde::{Deserialize, Serialize};

use crate::{actor::ActorKey, sandbox::firecracker::shape::VmShape};

const DISK: &str = "slot.img";
const VMSTATE: &str = "vmstate";
const MEMORY: &str = "memory";
const SNAPSHOT: &str = "snapshot.json";

pub(super) struct ParkedDatabases {
    directory: PathBuf,
    retention: Duration,
    disk_share: f64,
}

/// What an idle actor left on this node.
pub(super) struct Parked {
    pub disk: PathBuf,
    pub snapshot: Option<Snapshot>,
}

/// A suspended VM of the actor: restored, it resumes with its host, executor and database open.
pub(super) struct Snapshot {
    pub vmstate: PathBuf,
    pub memory: PathBuf,
    pub info: SnapshotInfo,
}

#[derive(Serialize, Deserialize)]
pub(super) struct SnapshotInfo {
    pub shape: VmShape,
    /// The token the suspended host's control server accepts.
    pub token: String,
}

impl ParkedDatabases {
    pub fn new(directory: PathBuf, retention: Duration, disk_share: f64) -> Self {
        Self {
            directory,
            retention,
            disk_share,
        }
    }

    /// What this node holds for the actor, if it is young enough to keep. The caller moves the
    /// files it uses; [`Self::discard`] deletes the rest.
    pub fn take(&self, actor: &ActorKey) -> Option<Parked> {
        let directory = self.path(actor);
        let modified = std::fs::metadata(directory.join(DISK))
            .ok()?
            .modified()
            .ok()?;
        let age = SystemTime::now()
            .duration_since(modified)
            .unwrap_or_default();
        if age >= self.retention {
            return None;
        }
        let snapshot = std::fs::read(directory.join(SNAPSHOT))
            .ok()
            .and_then(|info| serde_json::from_slice(&info).ok())
            .map(|info| Snapshot {
                vmstate: directory.join(VMSTATE),
                memory: directory.join(MEMORY),
                info,
            });
        Some(Parked {
            disk: directory.join(DISK),
            snapshot,
        })
    }

    pub async fn discard(&self, actor: &ActorKey) {
        let _ = tokio::fs::remove_dir_all(self.path(actor)).await;
    }

    /// Keeps `disk`, which a VM unmounted cleanly, as the actor's parked database.
    pub async fn park(&self, actor: &ActorKey, disk: &Path) -> Result<()> {
        let directory = self.fresh(actor).await?;
        tokio::fs::rename(disk, directory.join(DISK)).await?;
        touch(&directory.join(DISK))
    }

    /// Keeps a suspended VM: its disk with the memory and device state taken with it.
    pub async fn suspend(
        &self,
        actor: &ActorKey,
        disk: &Path,
        vmstate: &Path,
        memory: &Path,
        info: &SnapshotInfo,
    ) -> Result<()> {
        let directory = self.fresh(actor).await?;
        tokio::fs::rename(vmstate, directory.join(VMSTATE)).await?;
        tokio::fs::rename(memory, directory.join(MEMORY)).await?;
        tokio::fs::write(directory.join(SNAPSHOT), serde_json::to_vec(info)?).await?;
        tokio::fs::rename(disk, directory.join(DISK)).await?;
        touch(&directory.join(DISK))
    }

    /// Deletes actors past the retention, then the oldest until the disk is below its share.
    pub async fn collect(&self) -> Result<()> {
        let entries = actors(&self.directory)?;
        let disk = nix::sys::statvfs::statvfs(&self.directory)?;
        let block = disk.fragment_size();
        let total = u64::from(disk.blocks()) * block;
        let used = total.saturating_sub(u64::from(disk.blocks_available()) * block);
        let limit = (total as f64 * self.disk_share) as u64;
        for path in evictions(entries, SystemTime::now(), self.retention, used, limit) {
            if let Err(error) = tokio::fs::remove_dir_all(&path).await {
                tracing::warn!(%error, path = %path.display(), "parked actor not deleted");
            }
        }
        Ok(())
    }

    async fn fresh(&self, actor: &ActorKey) -> Result<PathBuf> {
        let directory = self.path(actor);
        let _ = tokio::fs::remove_dir_all(&directory).await;
        tokio::fs::create_dir_all(&directory).await?;
        Ok(directory)
    }

    fn path(&self, actor: &ActorKey) -> PathBuf {
        use aws_lc_rs::digest::{SHA256, digest};
        use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
        self.directory
            .join(URL_SAFE_NO_PAD.encode(digest(&SHA256, actor.storage_key().as_str().as_bytes())))
    }
}

fn touch(path: &Path) -> Result<()> {
    std::fs::File::options()
        .write(true)
        .open(path)?
        .set_modified(SystemTime::now())?;
    Ok(())
}

pub(super) struct ParkedImage {
    pub path: PathBuf,
    pub modified: SystemTime,
    pub bytes: u64,
}

/// Each parked actor's directory, its last park time and the bytes its files hold on disk.
fn actors(directory: &Path) -> Result<Vec<ParkedImage>> {
    let Ok(entries) = std::fs::read_dir(directory) else {
        return Ok(Vec::new());
    };
    let mut actors = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let modified = std::fs::metadata(path.join(DISK))
            .and_then(|disk| disk.modified())
            .unwrap_or(SystemTime::UNIX_EPOCH);
        let bytes = std::fs::read_dir(&path)?
            .flatten()
            .filter_map(|file| file.metadata().ok())
            .map(|metadata| std::os::unix::fs::MetadataExt::blocks(&metadata) * 512)
            .sum();
        actors.push(ParkedImage {
            path,
            modified,
            bytes,
        });
    }
    Ok(actors)
}

/// Which actors to delete: every one older than `retention`, then the oldest until `used` bytes
/// of the disk fit under `limit`.
pub(super) fn evictions(
    mut images: Vec<ParkedImage>,
    now: SystemTime,
    retention: Duration,
    mut used: u64,
    limit: u64,
) -> Vec<PathBuf> {
    images.sort_by_key(|image| image.modified);
    let mut evicted = Vec::new();
    for image in images {
        let expired = now.duration_since(image.modified).unwrap_or_default() >= retention;
        if !expired && used <= limit {
            break;
        }
        used = used.saturating_sub(image.bytes);
        evicted.push(image.path);
    }
    evicted
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/parked.rs"]
mod tests;
