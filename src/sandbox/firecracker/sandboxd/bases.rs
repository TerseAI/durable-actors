//! A VM's host only marks its base due when it parks; sandboxd uploads it from the parked disk.

use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Result, ensure};
use ext4_view::Ext4;

use crate::{
    actor::ActorKey,
    bucket::{Bucket, GcsBucket},
    node_cache::{BaseUploads, due_base},
    storage::SnapshotRef,
};

/// Above the 10 GB database cap.
const MAX_BASE_BYTES: u64 = 12 << 30;
const MAX_RECORD_BYTES: u64 = 64 << 10;

pub(super) struct ParkedBases {
    uploads: Option<BaseUploads>,
    staging: PathBuf,
}

impl ParkedBases {
    pub async fn connect(bucket: Option<&str>, staging: PathBuf) -> Result<Self> {
        let uploads = match bucket {
            Some(name) => {
                let credentials = google_cloud_auth::credentials::Builder::default().build()?;
                let bucket = GcsBucket::for_restore(name, credentials).await?;
                Some(BaseUploads::new(
                    Some(Arc::new(bucket) as Arc<dyn Bucket>),
                    staging.clone(),
                ))
            }
            None => None,
        };
        Ok(Self { uploads, staging })
    }

    /// The copy is made before the actor's next VM can take the disk; the upload runs after.
    pub async fn upload(&self, actor: &ActorKey, disk: PathBuf) {
        let Some(uploads) = &self.uploads else {
            return;
        };
        // A permit bounds the copies on disk; without one, this base waits for the actor's next park.
        let Some(permit) = uploads.try_permit() else {
            tracing::info!(event = "sqlite_base_skipped", "every base upload is in use");
            return;
        };
        let (owner, staging) = (actor.clone(), self.staging.clone());
        let copied = tokio::task::spawn_blocking(move || copy_out(&owner, &disk, &staging)).await;
        match copied
            .map_err(anyhow::Error::from)
            .and_then(|copied| copied)
        {
            Ok(Some((copy, snapshot, txid))) => {
                uploads
                    .start_staged(actor, (copy, permit), snapshot, txid)
                    .await
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(event = "sqlite_base_upload_failed", error = %format!("{error:#}"));
            }
        }
    }
}

fn copy_out(
    actor: &ActorKey,
    disk: &Path,
    staging: &Path,
) -> Result<Option<(tempfile::TempPath, SnapshotRef, u64)>> {
    let disk = Ext4::load_from_path(disk)?;
    let Some((database, snapshot, txid)) = due_base(actor, |path| read_record(&disk, path))? else {
        return Ok(None);
    };
    let mut source = disk.open(database.as_str())?;
    ensure!(
        source.metadata().len() <= MAX_BASE_BYTES,
        "the parked database is larger than any database"
    );
    std::fs::create_dir_all(staging)?;
    let mut copy = tempfile::NamedTempFile::new_in(staging)?;
    std::io::copy(&mut source, copy.as_file_mut())?;
    Ok(Some((copy.into_temp_path(), snapshot, txid)))
}

fn read_record(disk: &Ext4, path: &str) -> Result<Option<Vec<u8>>> {
    if !disk.exists(path)? {
        return Ok(None);
    }
    ensure!(
        disk.metadata(path)?.len() <= MAX_RECORD_BYTES,
        "the parked record is too large"
    );
    Ok(Some(disk.read(path)?))
}

#[cfg(all(test, target_os = "linux"))]
#[path = "../../../../tests/unit/sandbox/firecracker/bases.rs"]
mod tests;
