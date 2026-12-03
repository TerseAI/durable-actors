use super::*;
use std::{collections::HashSet, time::Duration};
use tokio_util::sync::CancellationToken;

const BACKFILL_INTERVAL: Duration = Duration::from_secs(10 * 60);
const BACKFILL_LOCK: &str = "log-manifest-backfill";
const CONCURRENT_MOVES: usize = 16;
const ARCHIVE_PREFIX: &str = "durable-actors-v3-snapshots-";

/// Manifests while a cluster moves them from the archive to PostgreSQL. New manifests go to both,
/// so control planes still in bucket mode find them during the rollout; reads merge both, since
/// hosts that predate the move still publish to the archive.
pub(crate) struct MovingManifests {
    postgres: PostgresManifests,
    archive: Arc<dyn Bucket>,
}

impl MovingManifests {
    pub(crate) fn new(postgres: PostgresManifests, archive: Arc<dyn Bucket>) -> Self {
        Self { postgres, archive }
    }

    /// Copies archive manifests to PostgreSQL every interval for as long as this mode runs. One
    /// control plane at a time does this, holding a PostgreSQL lock.
    pub(crate) fn start_backfill(self: Arc<Self>, stop: CancellationToken) {
        tokio::spawn(async move {
            loop {
                let lock = match self
                    .postgres
                    .database()
                    .try_advisory_lock(BACKFILL_LOCK)
                    .await
                {
                    Ok(lock) => lock,
                    Err(error) => {
                        tracing::warn!(error = %format!("{error:#}"), "manifest backfill lock deferred");
                        None
                    }
                };
                while lock.as_ref().is_some_and(|lock| !lock.is_lost()) {
                    if let Err(error) = self.backfill().await {
                        tracing::warn!(error = %format!("{error:#}"), "manifest backfill deferred");
                    }
                    if !wait(&stop).await {
                        return;
                    }
                }
                if lock.is_none() && !wait(&stop).await {
                    return;
                }
            }
        });
    }

    /// Copies every archive manifest PostgreSQL lacks, a listing page at a time, and returns how
    /// many it could not copy.
    pub(crate) async fn backfill(&self) -> Result<usize> {
        let started = std::time::Instant::now();
        let (mut found, mut moved, mut remaining) = (0, 0, 0);
        let mut page = String::new();
        loop {
            let (keys, next) = self
                .archive
                .page_ending(ARCHIVE_PREFIX, ".manifest", &page)
                .await?;
            found += keys.len();
            let missing = self.missing(keys).await?;
            let count: usize = missing.values().map(Vec::len).sum();
            let copied = self.copy_page(missing).await;
            moved += copied;
            remaining += count - copied;
            if next.is_empty() {
                break;
            }
            page = next;
        }
        tracing::info!(
            event = "manifest_backfill",
            found,
            moved,
            remaining,
            duration_ms = started.elapsed().as_secs_f64() * 1000.0
        );
        Ok(remaining)
    }

    /// The manifest keys PostgreSQL lacks, by their epoch's archive prefix.
    async fn missing(&self, keys: Vec<String>) -> Result<BTreeMap<String, Vec<String>>> {
        let ids: Vec<&str> = keys.iter().filter_map(|key| segment_id(key)).collect();
        let moved: HashSet<String> = self
            .postgres
            .database()
            .query(
                "SELECT segment_id FROM log_manifests WHERE segment_id = ANY($1)",
                &[&ids],
            )
            .await?
            .into_iter()
            .map(|row| row.get(0))
            .collect();
        let mut missing: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for key in keys {
            if segment_id(&key).is_some_and(|id| moved.contains(id)) {
                continue;
            }
            let epoch = key.rsplit_once("log~").map_or("", |(epoch, _)| epoch);
            missing.entry(epoch.to_owned()).or_default().push(key);
        }
        Ok(missing)
    }

    /// Copies each epoch's manifests, listing the epoch once to see whether it is legacy, and
    /// returns how many it copied.
    async fn copy_page(&self, missing: BTreeMap<String, Vec<String>>) -> usize {
        stream::iter(missing)
            .map(|(epoch, keys): (String, Vec<String>)| async move {
                let legacy = match self.archive.list(&epoch).await {
                    Ok(listed) => listed.iter().any(|key| legacy(key)),
                    Err(error) => {
                        tracing::warn!(error = %format!("{error:#}"), "manifest backfill could not list an epoch");
                        return 0;
                    }
                };
                let mut copied = 0;
                for key in keys {
                    match self.copy(&key, legacy).await {
                        Ok(()) => copied += 1,
                        Err(error) => {
                            tracing::warn!(error = %format!("{error:#}"), key, "manifest backfill could not copy a manifest")
                        }
                    }
                }
                copied
            })
            .buffer_unordered(CONCURRENT_MOVES)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .sum()
    }

    async fn copy(&self, key: &str, legacy: bool) -> Result<()> {
        let stored = self
            .archive
            .get(key)
            .await?
            .context("log manifest disappeared")?;
        let manifest: Manifest = serde_json::from_reader(stored.bytes.reader())?;
        ensure!(manifest.key()? == key, "manifest escaped its key");
        ensure!(
            self.postgres.insert(&manifest, legacy).await?,
            "conflicting log manifest"
        );
        Ok(())
    }
}

#[async_trait]
impl ManifestStore for MovingManifests {
    async fn publish(&self, manifest: &Manifest) -> Result<bool> {
        let archive = ArchiveManifests::new(self.archive.clone());
        let (postgres, archived) =
            tokio::try_join!(self.postgres.publish(manifest), archive.publish(manifest))?;
        Ok(postgres && archived)
    }

    async fn list(&self, actor: &ActorKey, epochs: &[u64]) -> Result<Vec<EpochListing>> {
        let archive = ArchiveManifests::new(self.archive.clone());
        let (rows, archived) = tokio::try_join!(
            self.postgres.rows(actor, epochs),
            archive.list(actor, epochs)
        )?;
        Ok(rows
            .into_iter()
            .zip(archived)
            .map(|(rows, archived)| EpochListing {
                keys: archived.keys,
                manifests: rows.manifests,
            })
            .collect())
    }
}

/// The segment a manifest key names.
pub(crate) fn segment_id(key: &str) -> Option<&str> {
    key.rsplit_once("~log~")?.1.strip_suffix(".manifest")
}

/// Waits one backfill interval; `false` once the control plane stops.
async fn wait(stop: &CancellationToken) -> bool {
    tokio::select! {
        _ = stop.cancelled() => false,
        _ = tokio::time::sleep(BACKFILL_INTERVAL) => true,
    }
}
