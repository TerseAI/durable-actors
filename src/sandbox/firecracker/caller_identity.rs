use std::{sync::Arc, time::Duration};

use anyhow::Result;
use async_trait::async_trait;

pub(crate) mod kubernetes;

const VERDICT_TTL: Duration = Duration::from_secs(60);
const MAX_VERDICTS: u64 = 1024;

pub(crate) trait Credentials: Send + Sync {
    fn current(&self) -> Result<Arc<str>>;
}

#[async_trait]
pub(crate) trait Verifier: Send + Sync {
    async fn allows(&self, token: &str) -> Result<bool>;
}

pub(crate) struct Cached<V> {
    verifier: V,
    /// Keyed by the token's SHA-256, so no token is kept.
    verdicts: moka::future::Cache<[u8; 32], bool>,
}

impl<V: Verifier> Cached<V> {
    pub fn new(verifier: V) -> Self {
        Self {
            verifier,
            verdicts: moka::future::Cache::builder()
                .max_capacity(MAX_VERDICTS)
                .time_to_live(VERDICT_TTL)
                .build(),
        }
    }
}

#[async_trait]
impl<V: Verifier> Verifier for Cached<V> {
    async fn allows(&self, token: &str) -> Result<bool> {
        let key = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, token.as_bytes());
        let key: [u8; 32] = key.as_ref().try_into()?;
        self.verdicts
            .try_get_with(key, self.verifier.allows(token))
            .await
            .map_err(|error| anyhow::anyhow!("token not verified: {error:#}"))
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/firecracker/caller_identity.rs"]
mod tests;
