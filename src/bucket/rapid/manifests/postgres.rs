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
        let json = serde_json::to_value(manifest)?;
        if self.insert_all(&[(manifest.clone(), legacy)]).await? == 1 {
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

    /// Inserts manifests with their legacy flags in one statement, keeping rows that already
    /// exist, and returns how many it added.
    pub(super) async fn insert_all(&self, manifests: &[(Manifest, bool)]) -> Result<u64> {
        let mut columns = Columns::default();
        for (manifest, legacy) in manifests {
            columns.push(manifest, *legacy)?;
        }
        self.database
            .execute(
                "INSERT INTO log_manifests \
                 (segment_id, project_id, actor_name, actor_id, owner_epoch, manifest, legacy_archive, \
                 archive_actor) \
                 SELECT * FROM UNNEST($1::text[], $2::text[], $3::text[], $4::text[], $5::bigint[], \
                 $6::jsonb[], $7::bool[], $8::text[]) ON CONFLICT DO NOTHING",
                &[
                    &columns.segment_id,
                    &columns.project_id,
                    &columns.actor_name,
                    &columns.actor_id,
                    &columns.owner_epoch,
                    &columns.manifest,
                    &columns.legacy,
                    &columns.archive_actor,
                ],
            )
            .await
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

    /// The manifests of the actor whose archive names start with `archive_actor`, as the history
    /// sweep lists them: archive key, creation time and size.
    pub(crate) async fn swept(
        &self,
        archive_actor: &str,
    ) -> Result<Vec<(String, std::time::SystemTime, u64)>> {
        self.database
            .query(
                "SELECT manifest, created_at, octet_length(manifest::text) FROM log_manifests \
                 WHERE archive_actor = $1",
                &[&archive_actor],
            )
            .await?
            .into_iter()
            .map(|row| {
                let Json(manifest): Json<Manifest> = row.try_get(0)?;
                let bytes: i32 = row.try_get(2)?;
                Ok((manifest.key()?, row.try_get(1)?, u64::try_from(bytes)?))
            })
            .collect()
    }

    pub(crate) async fn get(&self, segment_id: &str) -> Result<Option<Manifest>> {
        self.database
            .query_opt(
                "SELECT manifest FROM log_manifests WHERE segment_id = $1",
                &[&segment_id],
            )
            .await?
            .map(|row| Ok(row.try_get::<_, Json<Manifest>>(0)?.0))
            .transpose()
    }

    pub(crate) async fn forget(&self, segment_id: &str) -> Result<()> {
        self.database
            .execute(
                "DELETE FROM log_manifests WHERE segment_id = $1",
                &[&segment_id],
            )
            .await?;
        Ok(())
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

/// Rows of `log_manifests` as column arrays for `UNNEST`.
#[derive(Default)]
struct Columns {
    segment_id: Vec<String>,
    project_id: Vec<String>,
    actor_name: Vec<String>,
    actor_id: Vec<String>,
    owner_epoch: Vec<i64>,
    manifest: Vec<serde_json::Value>,
    legacy: Vec<bool>,
    archive_actor: Vec<String>,
}

impl Columns {
    fn push(&mut self, manifest: &Manifest, legacy: bool) -> Result<()> {
        let actor = manifest.actor()?;
        let key = manifest.key()?;
        self.segment_id.push(manifest.id.clone());
        self.project_id.push(actor.project_id);
        self.actor_name.push(actor.actor_name);
        self.actor_id.push(actor.actor_id);
        self.owner_epoch
            .push(i64::try_from(manifest.stream.owner_epoch)?);
        self.manifest.push(serde_json::to_value(manifest)?);
        self.legacy.push(legacy);
        self.archive_actor.push(
            key.split_once('~')
                .context("invalid manifest key")?
                .0
                .to_owned(),
        );
        Ok(())
    }
}
