//! A cache: the host reuses a parked disk only while the actor's claim still matches, and GCS
//! holds the truth, so evicting one only slows a wake.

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

    /// Whatever else the VM left under the disk's name is deleted.
    pub async fn park(&self, actor: &ActorKey, disk: &Path) -> Result<Option<PathBuf>> {
        let parked = self.fresh(actor).await?.join(DISK);
        tokio::fs::rename(disk, &parked).await?;
        match open_disk(&parked) {
            Some(disk) => disk.set_modified(SystemTime::now())?,
            None => {
                self.discard(actor).await;
                return Ok(None);
            }
        }
        Ok(Some(parked))
    }

    pub async fn collect(&self) -> Result<DiskUse> {
        let directory = self.directory.clone();
        let (entries, disk) = tokio::task::spawn_blocking(move || {
            let entries = actors(&directory)?;
            let stat = nix::sys::statvfs::statvfs(&directory)?;
            let block = stat.fragment_size();
            let total_bytes = u64::from(stat.blocks()) * block;
            let disk = DiskUse {
                total_bytes,
                used_bytes: total_bytes.saturating_sub(u64::from(stat.blocks_available()) * block),
                parked_bytes: entries.iter().map(|entry| entry.bytes).sum(),
            };
            anyhow::Ok((entries, disk))
        })
        .await??;
        let limit = (disk.total_bytes as f64 * self.disk_share) as u64;
        let evicted = evictions(
            entries,
            SystemTime::now(),
            self.retention,
            disk.used_bytes,
            limit,
        );
        for path in evicted {
            if let Err(error) = tokio::fs::remove_dir_all(&path).await {
                tracing::warn!(%error, path = %path.display(), "parked actor not deleted");
            }
        }
        Ok(disk)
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

pub(super) struct DiskUse {
    pub total_bytes: u64,
    pub used_bytes: u64,
    pub parked_bytes: u64,
}

pub(super) struct ParkedImage {
    pub path: PathBuf,
    pub modified: SystemTime,
    pub bytes: u64,
}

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
