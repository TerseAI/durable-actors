//! Idle actors' database disks kept on the node's local SSD, one directory each. They are a cache:
//! the host reuses one only when the actor's claim still matches, and GCS holds the truth, so
//! evicting one costs a slower wake and nothing else.

use std::{
    fs::File,
    io::ErrorKind,
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

use anyhow::Result;

use super::jail::open_guest_file;
use crate::actor::ActorKey;

const DISK: &str = "slot.img";

pub(super) struct ParkedDatabases {
    directory: PathBuf,
    retention: Duration,
    disk_share: f64,
}

impl ParkedDatabases {
    pub fn new(directory: PathBuf, retention: Duration, disk_share: f64) -> Self {
        Self {
            directory,
            retention,
            disk_share,
        }
    }

    /// The disk this node holds for the actor, if it is young enough to keep. The caller moves
    /// it; [`Self::discard`] deletes what is left.
    pub fn take(&self, actor: &ActorKey) -> Option<PathBuf> {
        let disk = self.path(actor).join(DISK);
        let modified = open_disk(&disk)?.metadata().ok()?.modified().ok()?;
        let age = SystemTime::now()
            .duration_since(modified)
            .unwrap_or_default();
        (age < self.retention).then_some(disk)
    }

    pub async fn discard(&self, actor: &ActorKey) {
        let _ = tokio::fs::remove_dir_all(self.path(actor)).await;
    }

    /// Keeps `disk`, which a VM unmounted cleanly, as the actor's parked database. It moves out
    /// of the VM's jail first, then becomes the agent's own. Whatever else the VM left under the
    /// disk's name is deleted.
    pub async fn park(&self, actor: &ActorKey, disk: &Path) -> Result<()> {
        let parked = self.fresh(actor).await?.join(DISK);
        tokio::fs::rename(disk, &parked).await?;
        match open_disk(&parked) {
            Some(disk) => own(&disk)?,
            None => self.discard(actor).await,
        }
        Ok(())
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

/// Takes a parked disk from the user of the VM that wrote it, and notes when it was parked.
fn own(disk: &File) -> std::io::Result<()> {
    use nix::unistd::{getegid, geteuid};
    use std::os::unix::fs::{PermissionsExt, fchown};
    fchown(disk, Some(geteuid().as_raw()), Some(getegid().as_raw()))?;
    disk.set_permissions(PermissionsExt::from_mode(0o600))?;
    disk.set_modified(SystemTime::now())
}

/// The parked disk at `path`, if there is one. It came out of a jail whose VM's user could have
/// left something else under its name, which is refused.
fn open_disk(path: &Path) -> Option<File> {
    match open_guest_file(path) {
        Ok(disk) => Some(disk),
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        Err(error) => {
            tracing::warn!(event = "firecracker_parked_disk_refused", %error,
                path = %path.display(), "parked disk refused");
            None
        }
    }
}

pub(super) struct ParkedImage {
    pub path: PathBuf,
    pub modified: SystemTime,
    pub bytes: u64,
}

/// The bytes the parked actors under `directory` hold on disk.
pub(super) fn held_bytes(directory: &Path) -> Result<u64> {
    Ok(actors(directory)?.iter().map(|actor| actor.bytes).sum())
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
