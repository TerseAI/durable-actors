use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use futures_util::future::BoxFuture;
use tokio_util::task::AbortOnDropHandle;

use super::restores::SlotStorage;
use crate::{actor::ActorKey, bucket::Bucket, storage::SnapshotRef};

/// Uploads at once per node, so a wave of sleeping actors shares the node's network.
const CONCURRENT_UPLOADS: usize = 4;
/// A cache inside its host's VM stops with the host, so its upload runs inside the park, for as
/// long as the parking host gives it. A host that names no time is one asked to stop.
const HOST_UPLOAD_BUDGET: Duration = Duration::from_secs(8);
/// The slowest transfer rate storage operations allow, which an upload must fit its budget at.
const HOST_UPLOAD_BYTES_PER_SECOND: u64 = 32 * 1024 * 1024;

/// Uploads parked databases as bases, after their hosts have exited and outside any sandbox.
/// Each upload reads its own copy, made once it has an upload permit so waiting uploads hold no
/// disk. A host can take its file back once the copy is made without stopping the upload: an
/// actor that wakes more often than its base takes to upload would otherwise never get one.
pub(super) struct BaseUploads {
    bucket: Option<Arc<dyn Bucket>>,
    /// Uploads with the parking host's forwarded storage access, before the park returns.
    with_host: bool,
    staging: PathBuf,
    running: tokio::sync::Mutex<HashMap<String, Upload>>,
    permits: Arc<tokio::sync::Semaphore>,
}

struct Upload {
    stage: tokio::sync::watch::Receiver<Stage>,
    task: AbortOnDropHandle<()>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Stage {
    Waiting,
    Copying,
    Copied,
}

impl BaseUploads {
    /// Uploads to `bucket`, copying parked databases into `staging` first.
    pub fn new(bucket: Option<Arc<dyn Bucket>>, staging: PathBuf) -> Self {
        Self {
            bucket,
            with_host: false,
            staging,
            running: tokio::sync::Mutex::new(HashMap::new()),
            permits: Arc::new(tokio::sync::Semaphore::new(CONCURRENT_UPLOADS)),
        }
    }

    /// Uploads for a cache with no bucket of its own that stops with its host: each base goes to
    /// the archive the parking host forwards access to, and is there before the park returns.
    pub fn with_host(staging: PathBuf) -> Self {
        Self {
            with_host: true,
            ..Self::new(None, staging)
        }
    }

    /// Uploads the database parked at `path` as the actor's base at `snapshot`, unless an earlier
    /// base of the actor's is still uploading from its copy. `storage` is the parking host's, as
    /// is `budget`, the time it waits for an upload that runs inside its park.
    pub async fn start(
        &self,
        actor: &ActorKey,
        path: PathBuf,
        snapshot: SnapshotRef,
        txid: u64,
        storage: Option<SlotStorage>,
        budget: Option<Duration>,
    ) {
        if self.with_host {
            let archive = Box::pin(forwarded_archive(storage));
            let budget = budget.unwrap_or(HOST_UPLOAD_BUDGET);
            return upload_within(budget, archive, &path, &snapshot, txid).await;
        }
        let Some(bucket) = self.bucket.clone() else {
            tracing::warn!(event = "sqlite_base_skipped", "no base bucket configured");
            return;
        };
        let key = super::actor_digest(actor);
        let mut running = self.running.lock().await;
        running.retain(|_, upload| !upload.task.is_finished());
        if running
            .get(&key)
            .is_some_and(|upload| *upload.stage.borrow() == Stage::Copied)
        {
            tracing::info!(
                event = "sqlite_base_skipped",
                "an earlier base is still uploading"
            );
            return;
        }
        // Opened while the park holds the file, so a host taking it back mid-copy can't move it first.
        let source = match parked_file(&path) {
            Ok(source) => source,
            Err(error) => {
                tracing::warn!(event = "sqlite_base_upload_failed", error = %format!("{error:#}"));
                return;
            }
        };
        let (stage, watching) = tokio::sync::watch::channel(Stage::Waiting);
        let (staging, permits) = (self.staging.clone(), self.permits.clone());
        let task = AbortOnDropHandle::new(tokio::spawn(async move {
            let Ok(_permit) = permits.acquire_owned().await else {
                return;
            };
            stage.send_replace(Stage::Copying);
            let copy = copy(source, &staging).await;
            stage.send_replace(Stage::Copied);
            match copy {
                Ok(copy) => upload(bucket.as_ref(), &copy, &snapshot, txid).await,
                Err(error) => {
                    tracing::warn!(event = "sqlite_base_upload_failed", error = %format!("{error:#}"));
                }
            }
        }));
        running.insert(
            key,
            Upload {
                stage: watching,
                task,
            },
        );
    }

    /// Frees the actor's parked file to move: drops an upload still waiting for a permit, which
    /// has not read it, and returns one still copying it, to wait for.
    pub async fn release(&self, actor: &ActorKey) -> Option<tokio::sync::watch::Receiver<Stage>> {
        let key = super::actor_digest(actor);
        let mut running = self.running.lock().await;
        let stage = running.get(&key).map(|upload| *upload.stage.borrow());
        match stage {
            Some(Stage::Waiting) => {
                running.remove(&key);
                None
            }
            Some(Stage::Copying) => running.get(&key).map(|upload| upload.stage.clone()),
            Some(Stage::Copied) | None => None,
        }
    }
}

/// Uploads the parked database at `path` to the bucket `archive` opens, giving up after `budget`.
/// A database too large to upload in that time is skipped, and its base stays due.
async fn upload_within(
    budget: Duration,
    archive: BoxFuture<'_, Result<Arc<dyn Bucket>>>,
    path: &Path,
    snapshot: &SnapshotRef,
    txid: u64,
) {
    let bytes = tokio::fs::metadata(path).await.map_or(0, |file| file.len());
    if bytes > max_upload_bytes(budget) {
        tracing::warn!(
            event = "sqlite_base_skipped",
            bytes,
            "database is too large to upload before its host stops"
        );
        return;
    }
    let uploading = async {
        match archive.await {
            Ok(bucket) => upload(bucket.as_ref(), path, snapshot, txid).await,
            Err(error) => {
                tracing::warn!(event = "sqlite_base_upload_failed", error = %format!("{error:#}"))
            }
        }
    };
    if tokio::time::timeout(budget, uploading).await.is_err() {
        tracing::warn!(
            event = "sqlite_base_upload_failed",
            state_version = snapshot.state_version,
            bytes,
            "base upload timed out"
        );
    }
}

/// What `budget` uploads at the slowest rate a transfer is allowed.
fn max_upload_bytes(budget: Duration) -> u64 {
    (budget.as_secs_f64() * HOST_UPLOAD_BYTES_PER_SECOND as f64) as u64
}

/// The archive bucket of the host's actor, written with the host's own scope.
async fn forwarded_archive(storage: Option<SlotStorage>) -> Result<Arc<dyn Bucket>> {
    let storage = storage.context("the host forwarded no storage access")?;
    let (_, archive) = storage
        .persistence
        .rapid_settings()
        .context("Rapid persistence required")?;
    let credentials = crate::bucket::forwarded_token(storage.access_token.clone());
    Ok(Arc::new(
        crate::bucket::GcsBucket::for_restore(archive, credentials).await?,
    ))
}

/// The parked database, opened only as a regular file: a host may have left a symlink there.
fn parked_file(path: &Path) -> Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    let source = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(nix::libc::O_NOFOLLOW)
        .open(path)?;
    ensure!(
        source.metadata()?.is_file(),
        "parked database is not a file"
    );
    Ok(source)
}

/// A copy of the parked database in `staging`, deleted when dropped.
async fn copy(mut source: std::fs::File, staging: &Path) -> Result<tempfile::TempPath> {
    let staging = staging.to_owned();
    tokio::task::spawn_blocking(move || {
        std::fs::create_dir_all(&staging)?;
        let mut copy = tempfile::NamedTempFile::new_in(&staging)?;
        std::io::copy(&mut source, copy.as_file_mut())?;
        Ok(copy.into_temp_path())
    })
    .await?
}

async fn upload(bucket: &dyn Bucket, copy: &Path, snapshot: &SnapshotRef, txid: u64) {
    let started = Instant::now();
    let (uploaded, resources) = crate::process_usage::measure(crate::bucket::upload_sqlite_base(
        bucket, snapshot, txid, copy,
    ))
    .await;
    let duration_ms = started.elapsed().as_secs_f64() * 1000.0;
    match uploaded {
        Ok(bytes) => tracing::info!(
            event = "sqlite_base_uploaded",
            state_version = snapshot.state_version,
            bytes,
            cpu_ms = resources.cpu_ms,
            peak_rss_bytes = resources.peak_rss_bytes,
            duration_ms
        ),
        Err(error) => tracing::warn!(
            event = "sqlite_base_upload_failed",
            state_version = snapshot.state_version,
            error = %format!("{error:#}"),
            cpu_ms = resources.cpu_ms, peak_rss_bytes = resources.peak_rss_bytes,
            duration_ms
        ),
    }
}

#[cfg(test)]
#[path = "../../tests/unit/node_cache/bases.rs"]
mod tests;
