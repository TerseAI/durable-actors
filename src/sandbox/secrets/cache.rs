use std::{collections::HashMap, sync::Mutex, time::Duration};

use anyhow::Result;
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
    /// Counts the writes to a project's secrets; a set is cached under the count it was read at.
    async fn generation(&self, project_id: &str) -> Result<u64>;
    async fn advance(&self, project_id: &str) -> Result<()>;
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

    async fn generation(&self, project_id: &str) -> Result<u64> {
        let mut command = redis::cmd("GET");
        command.arg(self.key(&format!("gen:{project_id}")));
        Ok(self.redis.run::<Option<u64>>(command).await?.unwrap_or(0))
    }

    async fn advance(&self, project_id: &str) -> Result<()> {
        let mut command = redis::cmd("INCR");
        command.arg(self.key(&format!("gen:{project_id}")));
        self.redis.run::<u64>(command).await.map(drop)
    }
}

/// The cache of a control plane that runs without Redis.
pub(crate) struct MemorySecretCache {
    sets: moka::future::Cache<String, Vec<u8>>,
    generations: Mutex<HashMap<String, u64>>,
}

impl Default for MemorySecretCache {
    fn default() -> Self {
        Self {
            sets: moka::future::Cache::builder()
                .time_to_live(CACHE_TTL)
                .max_capacity(MEMORY_BYTES)
                .weigher(|entry: &String, sealed: &Vec<u8>| (entry.len() + sealed.len()) as u32)
                .build(),
            generations: Mutex::default(),
        }
    }
}

#[async_trait]
impl SecretCache for MemorySecretCache {
    async fn get(&self, entry: &str) -> Result<Option<Vec<u8>>> {
        Ok(self.sets.get(entry).await)
    }

    async fn put(&self, entry: &str, sealed: Vec<u8>) -> Result<()> {
        self.sets.insert(entry.to_owned(), sealed).await;
        Ok(())
    }

    async fn generation(&self, project_id: &str) -> Result<u64> {
        Ok(self
            .generations
            .lock()
            .unwrap()
            .get(project_id)
            .copied()
            .unwrap_or(0))
    }

    async fn advance(&self, project_id: &str) -> Result<()> {
        *self
            .generations
            .lock()
            .unwrap()
            .entry(project_id.to_owned())
            .or_default() += 1;
        Ok(())
    }
}
