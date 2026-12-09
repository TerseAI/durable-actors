//! Secret delivery to actor hosts: the control plane resolves a project's secrets while the
//! actor's sandbox starts and sends them with the host's assignment.

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Result, anyhow, ensure};
use async_trait::async_trait;
use futures_util::{
    FutureExt,
    future::{BoxFuture, Shared},
};
use serde::{Deserialize, Serialize};

pub(crate) mod cache;
pub(crate) mod google;
mod key;
pub(crate) mod postgres;
pub(crate) mod sqlite;

pub(crate) use cache::SecretCache;
pub(crate) use key::SecretKey;

const MAX_PROJECT_BYTES: usize = 64 * 1024;
const MAX_VALUE_BYTES: usize = 32 * 1024;
/// How long a failed read keeps wakes from reading the store again.
const FAILURE_TTL: Duration = Duration::from_secs(5);
/// Longer than a read's cache write can take to land after the store answered.
const LATE_CACHE_WRITE: Duration = Duration::from_secs(1);
const RESERVED_PREFIXES: [&str; 5] = [
    "DURABLE_ACTORS_",
    "DURABLE_OBJECT_",
    "MODAL_",
    "LD_",
    "DYLD_",
];
const RESERVED_NAMES: [&str; 3] = ["NODE_OPTIONS", "NODE_PATH", "PATH"];

/// What a host's assignment asks for: a project's secrets at one revision of its secret set.
#[async_trait]
pub(crate) trait SecretResolver: Send + Sync {
    async fn resolve(&self, project_id: &str, revision: &[String]) -> Result<CustomerSecrets>;
}

/// A project's secrets could not be read. The cause is logged where the read failed and is not
/// carried here: this is what the caller of a wake is told.
#[derive(Debug)]
pub(crate) struct SecretsUnavailable;

impl std::fmt::Display for SecretsUnavailable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("the project's secrets are unavailable; retry shortly")
    }
}

impl std::error::Error for SecretsUnavailable {}

/// Where projects' secrets are kept. A project without secrets resolves to an empty set.
#[async_trait]
pub(crate) trait SecretStore: Send + Sync {
    async fn resolve(&self, project_id: &str) -> Result<CustomerSecrets>;
}

/// A store the control plane writes itself.
#[async_trait]
pub(crate) trait SecretWriter: Send + Sync {
    async fn put(&self, project_id: &str, secrets: &CustomerSecrets) -> Result<()>;
    async fn delete(&self, project_id: &str) -> Result<()>;
}

/// Writes through `writer`, then drops the project's cached sets so its next wake reads them.
pub(crate) struct ClearingWriter {
    writer: Arc<dyn SecretWriter>,
    secrets: Arc<CachedSecrets>,
}

impl ClearingWriter {
    pub(crate) fn new(writer: Arc<dyn SecretWriter>, secrets: Arc<CachedSecrets>) -> Self {
        Self { writer, secrets }
    }

    /// A read that began before the write can still cache the old set, so it is dropped again.
    async fn clear(&self, project_id: &str) -> Result<()> {
        self.secrets.forget(project_id).await?;
        let (secrets, project_id) = (self.secrets.clone(), project_id.to_owned());
        tokio::spawn(async move {
            tokio::time::sleep(LATE_CACHE_WRITE).await;
            if let Err(error) = secrets.cache.forget(&project_id).await {
                warn_unavailable(&error);
            }
        });
        Ok(())
    }
}

#[async_trait]
impl SecretWriter for ClearingWriter {
    async fn put(&self, project_id: &str, secrets: &CustomerSecrets) -> Result<()> {
        self.writer.put(project_id, secrets).await?;
        self.clear(project_id).await
    }

    async fn delete(&self, project_id: &str) -> Result<()> {
        self.writer.delete(project_id).await?;
        self.clear(project_id).await
    }
}

pub(crate) struct NoSecrets;

#[async_trait]
impl SecretResolver for NoSecrets {
    async fn resolve(&self, _: &str, _: &[String]) -> Result<CustomerSecrets> {
        Ok(CustomerSecrets::default())
    }
}

/// Resolves from `store`, keeping each revision's set encrypted in `cache`.
pub(crate) struct CachedSecrets {
    store: Arc<dyn SecretStore>,
    cache: Arc<dyn SecretCache>,
    key: Arc<SecretKey>,
    /// When each revision's last failed read stops being remembered.
    failures: Mutex<HashMap<String, Instant>>,
    /// Reads under way, so starts that miss the same entry together share one read of the store.
    /// A read stays until its set is cached.
    reads: Arc<Mutex<HashMap<String, SharedRead>>>,
}

type SharedRead = Shared<BoxFuture<'static, Option<CustomerSecrets>>>;

impl CachedSecrets {
    pub(crate) fn new(
        store: Arc<dyn SecretStore>,
        cache: Arc<dyn SecretCache>,
        key: Arc<SecretKey>,
    ) -> Self {
        Self {
            store,
            cache,
            key,
            failures: Mutex::default(),
            reads: Arc::default(),
        }
    }

    async fn forget(&self, project_id: &str) -> Result<()> {
        let prefix = format!("{project_id}:");
        self.reads
            .lock()
            .unwrap()
            .retain(|entry, _| !entry.starts_with(&prefix));
        self.cache.forget(project_id).await
    }

    fn available(&self, entry: &str) -> Result<()> {
        let remembered = self.failures.lock().unwrap().get(entry).copied();
        ensure!(
            remembered.is_none_or(|until| until <= Instant::now()),
            SecretsUnavailable
        );
        Ok(())
    }

    /// Keeps wakes off a store that failed for [`FAILURE_TTL`].
    fn remember_failure(&self, entry: String) {
        let now = Instant::now();
        let mut failures = self.failures.lock().unwrap();
        failures.retain(|_, until| *until > now);
        failures.insert(entry, now + FAILURE_TTL);
    }

    /// A cache that fails or holds an entry that doesn't decrypt is a miss.
    async fn cached(&self, entry: &str) -> Option<CustomerSecrets> {
        let found = async {
            let Some(sealed) = self.cache.get(entry).await? else {
                return Ok(None);
            };
            CustomerSecrets::from_json(&self.key.open(entry, sealed)?).map(Some)
        };
        found.await.unwrap_or_else(|error: anyhow::Error| {
            warn_unavailable(&error);
            None
        })
    }

    /// Joins the read under way for `entry`, or starts one that caches what it finds.
    async fn read_once(&self, entry: String, project_id: &str) -> Result<CustomerSecrets> {
        let shared = {
            let mut reads = self.reads.lock().unwrap();
            let read = reads.entry(entry.clone()).or_insert_with(|| {
                let (store, cache, key) =
                    (self.store.clone(), self.cache.clone(), self.key.clone());
                let (reads, entry, project_id) =
                    (self.reads.clone(), entry.clone(), project_id.to_owned());
                async move {
                    let secrets = read(store.as_ref(), &project_id).await.ok();
                    match &secrets {
                        Some(secrets) => remember(cache, &key, entry, secrets, reads),
                        None => drop(reads.lock().unwrap().remove(&entry)),
                    }
                    secrets
                }
                .boxed()
                .shared()
            });
            read.clone()
        };
        shared.await.ok_or_else(|| {
            self.remember_failure(entry);
            SecretsUnavailable.into()
        })
    }
}

/// Written beside the wake, which already has its secrets; the read under way for `entry` ends
/// once the cache holds them.
fn remember(
    cache: Arc<dyn SecretCache>,
    key: &SecretKey,
    entry: String,
    secrets: &CustomerSecrets,
    reads: Arc<Mutex<HashMap<String, SharedRead>>>,
) {
    let sealed = key.seal(&entry, secrets.to_json());
    tokio::spawn(async move {
        let cached = async { cache.put(&entry, sealed?).await };
        if let Err(error) = cached.await {
            warn_unavailable(&error);
        }
        reads.lock().unwrap().remove(&entry);
    });
}

#[async_trait]
impl SecretResolver for CachedSecrets {
    async fn resolve(&self, project_id: &str, revision: &[String]) -> Result<CustomerSecrets> {
        let entry = cache_entry(project_id, revision);
        self.available(&entry)?;
        if let Some(secrets) = self.cached(&entry).await {
            return Ok(secrets);
        }
        self.read_once(entry, project_id).await
    }
}

/// Reads local development's store at every start, so a written set applies to the next host.
pub(crate) struct StoredSecrets(pub(crate) Arc<dyn SecretStore>);

#[async_trait]
impl SecretResolver for StoredSecrets {
    async fn resolve(&self, project_id: &str, _: &[String]) -> Result<CustomerSecrets> {
        read(self.0.as_ref(), project_id).await
    }
}

/// The caller is told only that the store failed; the cause is logged here.
async fn read(store: &dyn SecretStore, project_id: &str) -> Result<CustomerSecrets> {
    let read = store.resolve(project_id).await;
    read.and_then(CustomerSecrets::deliverable)
        .map_err(|error| {
            tracing::warn!(
                event = "secret_store_unavailable",
                project_id,
                error = %format!("{error:#}"),
                "project secrets could not be read"
            );
            SecretsUnavailable.into()
        })
}

/// Names a project's secret set at `revision`, so a changed set is another entry.
fn cache_entry(project_id: &str, revision: &[String]) -> String {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    let revision = serde_json::to_vec(revision).expect("revision is serializable");
    let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, &revision);
    format!("{project_id}:{}", URL_SAFE_NO_PAD.encode(digest.as_ref()))
}

fn warn_unavailable(error: &anyhow::Error) {
    tracing::warn!(
        event = "secret_cache_unavailable",
        error = %format!("{error:#}"),
        "secret cache unavailable; secrets resolved from their store"
    );
}

/// A project's secrets: the environment variables its actor code reads.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub(crate) struct CustomerSecrets(BTreeMap<String, String>);

impl CustomerSecrets {
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// What a store accepts: well-formed names, none reserved, within the size limits.
    pub(crate) fn accepted(self) -> Result<Self> {
        for name in self.0.keys() {
            ensure!(
                well_formed(name),
                "secret names start with a letter or underscore and hold up to 255 letters, digits and underscores"
            );
            ensure!(
                !reserved(name),
                "secret {name} is reserved by the actor runtime"
            );
        }
        self.within_limits()
    }

    /// What a host receives: reserved names left out, within the size limits.
    pub(crate) fn deliverable(mut self) -> Result<Self> {
        self.0.retain(|name, _| !reserved(name));
        self.within_limits()
    }

    /// For a host process that hands its environment to its executor, as local hosts do.
    pub(crate) fn into_environment(self) -> BTreeMap<String, String> {
        self.0
    }

    pub(crate) fn to_json(&self) -> Vec<u8> {
        serde_json::to_vec(&self.0).expect("secrets are serializable")
    }

    /// The parser's own error can quote the text it rejects, so it is not passed on.
    pub(crate) fn from_json(json: &[u8]) -> Result<Self> {
        serde_json::from_slice(json)
            .map_err(|_| anyhow!("project secrets must be a JSON object of strings"))
    }

    fn within_limits(self) -> Result<Self> {
        let mut total = 0;
        for (name, value) in &self.0 {
            ensure!(
                value.len() <= MAX_VALUE_BYTES,
                "secret {name} exceeds {MAX_VALUE_BYTES} bytes"
            );
            total += name.len() + value.len();
        }
        ensure!(
            total <= MAX_PROJECT_BYTES,
            "a project's secrets exceed {MAX_PROJECT_BYTES} bytes"
        );
        Ok(self)
    }
}

impl std::fmt::Debug for CustomerSecrets {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_map()
            .entries(self.0.keys().map(|name| (name, "[redacted]")))
            .finish()
    }
}

fn well_formed(name: &str) -> bool {
    let starts = name
        .bytes()
        .next()
        .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_');
    starts
        && name.len() <= 255
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn reserved(name: &str) -> bool {
    RESERVED_NAMES.contains(&name)
        || RESERVED_PREFIXES
            .iter()
            .any(|prefix| name.starts_with(prefix))
}

#[cfg(test)]
#[path = "../../tests/unit/sandbox/secrets.rs"]
mod tests;
