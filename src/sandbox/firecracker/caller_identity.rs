use std::{
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::Result;
use async_trait::async_trait;

pub(crate) mod kubernetes;

/// How long a denial, or an allowed token without an expiry, is remembered.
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
    verdicts: moka::future::Cache<[u8; 32], Verdict>,
}

#[derive(Clone, Copy)]
struct Verdict {
    allowed: bool,
    lasts: Duration,
}

impl<V: Verifier> Cached<V> {
    pub fn new(verifier: V) -> Self {
        Self {
            verifier,
            verdicts: moka::future::Cache::builder()
                .max_capacity(MAX_VERDICTS)
                .expire_after(VerdictExpiry)
                .build(),
        }
    }
}

#[async_trait]
impl<V: Verifier> Verifier for Cached<V> {
    async fn allows(&self, token: &str) -> Result<bool> {
        let key = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, token.as_bytes());
        let key: [u8; 32] = key.as_ref().try_into()?;
        let verdict = self
            .verdicts
            .try_get_with(key, async {
                let allowed = self.verifier.allows(token).await?;
                anyhow::Ok(Verdict {
                    allowed,
                    lasts: lasts(token, allowed),
                })
            })
            .await
            .map_err(|error| anyhow::anyhow!("token not verified: {error:#}"))?;
        Ok(verdict.allowed)
    }
}

/// An allowed token stays allowed until it expires; its expiry is trusted once it is verified.
fn lasts(token: &str, allowed: bool) -> Duration {
    #[derive(serde::Deserialize)]
    struct Claims {
        exp: u64,
    }
    let expires = allowed
        .then(|| jsonwebtoken::dangerous::insecure_decode::<Claims>(token).ok())
        .flatten();
    match expires {
        Some(claims) => Duration::from_secs(claims.claims.exp).saturating_sub(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default(),
        ),
        None => VERDICT_TTL,
    }
}

struct VerdictExpiry;

impl moka::Expiry<[u8; 32], Verdict> for VerdictExpiry {
    fn expire_after_create(&self, _: &[u8; 32], verdict: &Verdict, _: Instant) -> Option<Duration> {
        Some(verdict.lasts)
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/firecracker/caller_identity.rs"]
mod tests;
