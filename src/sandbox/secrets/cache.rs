use std::time::Duration;

use anyhow::{Result, ensure};
use async_trait::async_trait;

use crate::redis_client::Redis;

const CACHE_TTL: Duration = Duration::from_secs(300);
/// A lookup slower than this costs a wake more than reading the store.
const REDIS_TIMEOUT: Duration = Duration::from_millis(200);
const MEMORY_BYTES: u64 = 64 * 1024 * 1024;

/// Keeps encrypted secret sets between wakes, each for [`CACHE_TTL`].
#[async_trait]
pub(crate) trait SecretCache: Send + Sync {
    async fn get(&self, entry: &str) -> Result<Option<Vec<u8>>>;
    async fn put(&self, entry: &str, sealed: Vec<u8>) -> Result<()>;
    async fn forget(&self, project_id: &str) -> Result<()>;
}

/// The cache every control-plane replica shares.
pub(crate) struct RedisSecretCache {
    redis: Redis,
    namespace: String,
}

impl RedisSecretCache {
    pub(crate) fn new(redis: &Redis, namespace: &str) -> Result<Self> {
        Ok(Self {
            redis: redis.with_timeout(REDIS_TIMEOUT)?,
            namespace: namespace.into(),
        })
    }

    fn key(&self, entry: &str) -> String {
        format!("{}:{entry}", self.namespace)
    }
}

#[async_trait]
impl SecretCache for RedisSecretCache {
    async fn get(&self, entry: &str) -> Result<Option<Vec<u8>>> {
        let mut command = redis::cmd("GET");
        command.arg(self.key(entry));
        self.redis.run(command).await
    }

    async fn put(&self, entry: &str, sealed: Vec<u8>) -> Result<()> {
        let mut command = redis::cmd("SET");
        command
            .arg(self.key(entry))
            .arg(sealed)
            .arg("PX")
            .arg(CACHE_TTL.as_millis() as u64);
        self.redis.run(command).await
    }

    async fn forget(&self, project_id: &str) -> Result<()> {
        ensure!(
            !project_id.contains(['*', '?', '[', ']', '\\']),
            "project ID {project_id:?} is not a literal key pattern"
        );
        let pattern = self.key(&format!("{project_id}:*"));
        let mut cursor = 0u64;
        loop {
            let mut scan = redis::cmd("SCAN");
            scan.arg(cursor)
                .arg("MATCH")
                .arg(&pattern)
                .arg("COUNT")
                .arg(1000);
            let (next, keys): (u64, Vec<String>) = self.redis.run(scan).await?;
            if !keys.is_empty() {
                let mut unlink = redis::cmd("UNLINK");
                unlink.arg(keys);
                self.redis.run::<()>(unlink).await?;
            }
            if next == 0 {
                return Ok(());
            }
            cursor = next;
        }
    }
}

/// The cache of a control plane that runs without Redis.
pub(crate) struct MemorySecretCache(moka::future::Cache<String, Vec<u8>>);

impl Default for MemorySecretCache {
    fn default() -> Self {
        Self(
            moka::future::Cache::builder()
                .time_to_live(CACHE_TTL)
                .support_invalidation_closures()
                .max_capacity(MEMORY_BYTES)
                .weigher(|entry: &String, sealed: &Vec<u8>| (entry.len() + sealed.len()) as u32)
                .build(),
        )
    }
}

#[async_trait]
impl SecretCache for MemorySecretCache {
    async fn get(&self, entry: &str) -> Result<Option<Vec<u8>>> {
        Ok(self.0.get(entry).await)
    }

    async fn put(&self, entry: &str, sealed: Vec<u8>) -> Result<()> {
        self.0.insert(entry.to_owned(), sealed).await;
        Ok(())
    }

    async fn forget(&self, project_id: &str) -> Result<()> {
        let prefix = format!("{project_id}:");
        self.0
            .invalidate_entries_if(move |entry, _| entry.starts_with(&prefix))?;
        Ok(())
    }
}
