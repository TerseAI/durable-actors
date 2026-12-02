use super::*;
use crate::postgres::PostgresDatabase;
use tokio_postgres::types::Json;

/// Manifests as rows of `log_manifests`. Epochs with legacy archive objects are also listed in the
/// archive, which still holds their batches and markers.
pub(crate) struct PostgresManifests {
    database: PostgresDatabase,
    archive: ArchiveManifests,
}

/// An epoch's rows, and whether its archive holds legacy objects.
#[derive(Default)]
pub(super) struct EpochRows {
    pub manifests: Vec<Manifest>,
    pub legacy: bool,
}

impl PostgresManifests {
    pub(crate) fn new(database: PostgresDatabase, archive: Arc<dyn Bucket>) -> Self {
        Self {
            database,
            archive: ArchiveManifests::new(archive),
        }
    }

    pub(super) fn database(&self) -> &PostgresDatabase {
        &self.database
    }

    pub(super) async fn insert(&self, manifest: &Manifest, legacy: bool) -> Result<bool> {
        let actor = manifest.actor()?;
        let epoch = i64::try_from(manifest.stream.owner_epoch)?;
        let json = serde_json::to_value(manifest)?;
        let inserted = self
            .database
            .execute(
                "INSERT INTO log_manifests \
                 (segment_id, project_id, actor_name, actor_id, owner_epoch, manifest, legacy_archive) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT DO NOTHING",
                &[
                    &manifest.id,
                    &actor.project_id,
                    &actor.actor_name,
                    &actor.actor_id,
                    &epoch,
                    &json,
                    &legacy,
                ],
            )
            .await?;
        if inserted == 1 {
            return Ok(true);
        }
        let stored = self
            .database
            .query_opt(
                "SELECT manifest FROM log_manifests WHERE segment_id = $1",
                &[&manifest.id],
            )
            .await?
            .context("log manifest disappeared")?;
        let Json(stored): Json<serde_json::Value> = stored.try_get(0)?;
        Ok(stored == json)
    }

    pub(super) async fn rows(&self, actor: &ActorKey, epochs: &[u64]) -> Result<Vec<EpochRows>> {
        let wanted = epochs
            .iter()
            .map(|&epoch| i64::try_from(epoch))
            .collect::<Result<Vec<_>, _>>()?;
        let mut rows: BTreeMap<u64, EpochRows> = BTreeMap::new();
        for row in self
            .database
            .query(
                "SELECT owner_epoch, manifest, legacy_archive FROM log_manifests \
                 WHERE project_id = $1 AND actor_name = $2 AND actor_id = $3 \
                 AND owner_epoch = ANY($4)",
                &[
                    &actor.project_id,
                    &actor.actor_name,
                    &actor.actor_id,
                    &wanted,
                ],
            )
            .await?
        {
            let epoch = u64::try_from(row.try_get::<_, i64>(0)?)?;
            let Json(manifest) = row.try_get(1)?;
            let entry = rows.entry(epoch).or_default();
            entry.manifests.push(manifest);
            entry.legacy |= row.try_get::<_, bool>(2)?;
        }
        Ok(epochs
            .iter()
            .map(|epoch| rows.remove(epoch).unwrap_or_default())
            .collect())
    }
}

#[async_trait]
impl ManifestStore for PostgresManifests {
    async fn publish(&self, manifest: &Manifest) -> Result<bool> {
        self.insert(manifest, false).await
    }

    async fn list(&self, actor: &ActorKey, epochs: &[u64]) -> Result<Vec<EpochListing>> {
        let rows = self.rows(actor, epochs).await?;
        let legacy: Vec<u64> = epochs
            .iter()
            .zip(&rows)
            .filter(|(_, rows)| rows.legacy)
            .map(|(&epoch, _)| epoch)
            .collect();
        let mut archived = self.archive.list(actor, &legacy).await?.into_iter();
        Ok(rows
            .into_iter()
            .map(|rows| EpochListing {
                keys: match rows.legacy {
                    true => archived
                        .next()
                        .map(|listing| listing.keys)
                        .unwrap_or_default(),
                    false => BTreeSet::new(),
                },
                manifests: rows.manifests,
            })
            .collect())
    }
}
