//! Delivers work that is due — alarms and background tasks — and retries the attempts that fail.

use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result};
use async_trait::async_trait;
use tokio::{sync::Semaphore, task::JoinSet};
use tokio_util::sync::CancellationToken;

use crate::{actor::ActorKey, clock::Clock};

pub(super) const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(100);
pub(super) const MAX_IN_FLIGHT: usize = 100;
pub(super) const MAX_RETRIES: u32 = 6;
pub(super) const FIRST_RETRY_DELAY: Duration = Duration::from_secs(2);
pub(super) const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(15 * 60);
// A live delivery must finish before its claim expires, or another poll delivers it concurrently.
pub(super) const QUEUED_TIMEOUT: Duration = Duration::from_secs(20 * 60);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// One claimed delivery of due work.
pub(super) trait Claim: Send + Sync + 'static {
    /// Names the work in logs.
    const KIND: &'static str;
    fn actor(&self) -> &ActorKey;
    /// Failed attempts so far.
    fn retry_count(&self) -> u32;
}

#[async_trait]
pub(super) trait DueStore<C>: Send + Sync {
    async fn claim_due(&self, now_ms: i64, expired_before_ms: i64, limit: usize) -> Result<Vec<C>>;
    async fn finish(&self, claim: &C) -> Result<()>;
    /// Releases the claim and makes the work due again at `at_ms`, unless it was replaced or cancelled.
    async fn retry(&self, claim: &C, at_ms: i64) -> Result<()>;
}

#[async_trait]
pub(super) trait Delivery<C>: Send + Sync {
    async fn attempt(&self, claim: &C) -> Result<()>;
}

pub(super) fn start<C: Claim>(
    store: Arc<dyn DueStore<C>>,
    delivery: Arc<dyn Delivery<C>>,
    poll_interval: Duration,
    stop: CancellationToken,
) {
    tokio::spawn(run(store, delivery, poll_interval, stop));
}

pub(super) fn invocation_client() -> reqwest::Client {
    reqwest::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .timeout(ATTEMPT_TIMEOUT)
        .build()
        .expect("scheduled invocation HTTP client")
}

async fn run<C: Claim>(
    store: Arc<dyn DueStore<C>>,
    delivery: Arc<dyn Delivery<C>>,
    poll_interval: Duration,
    stop: CancellationToken,
) {
    let slots = Arc::new(Semaphore::new(MAX_IN_FLIGHT));
    let mut deliveries = JoinSet::new();
    loop {
        tokio::select! {
            _ = stop.cancelled() => return,
            _ = tokio::time::sleep(poll_interval) => {}
        }
        while deliveries.try_join_next().is_some() {}
        for claim in claim(&*store, slots.available_permits()).await {
            let slot = slots
                .clone()
                .try_acquire_owned()
                .expect("claims stay within free slots");
            let (store, delivery) = (store.clone(), delivery.clone());
            deliveries.spawn(async move {
                deliver(&*store, &*delivery, &claim).await;
                drop(slot);
            });
        }
    }
}

async fn claim<C: Claim>(store: &dyn DueStore<C>, limit: usize) -> Vec<C> {
    if limit == 0 {
        return Vec::new();
    }
    match claim_due(store, limit).await {
        Ok(claims) => claims,
        Err(error) => {
            tracing::warn!(error = %format!("{error:#}"), kind = C::KIND, "could not claim due work");
            Vec::new()
        }
    }
}

async fn claim_due<C: Claim>(store: &dyn DueStore<C>, limit: usize) -> Result<Vec<C>> {
    let now_ms = now_ms()?;
    let queued_timeout_ms = i64::try_from(QUEUED_TIMEOUT.as_millis())?;
    store
        .claim_due(now_ms, now_ms.saturating_sub(queued_timeout_ms), limit)
        .await
}

pub(super) async fn deliver<C: Claim>(
    store: &dyn DueStore<C>,
    delivery: &dyn Delivery<C>,
    claim: &C,
) {
    let (kind, actor) = (C::KIND, claim.actor().storage_key());
    let settled = match attempt(delivery, claim).await {
        Ok(()) => store.finish(claim).await,
        Err(error) if error.is::<super::access::AccessDisabled>() => return,
        Err(error) if claim.retry_count() < MAX_RETRIES => {
            tracing::warn!(error = %format!("{error:#}"), kind, %actor, retry_count = claim.retry_count(), "attempt failed; retrying");
            retry(store, claim).await
        }
        Err(error) => {
            tracing::warn!(error = %format!("{error:#}"), kind, %actor, "abandoned after retries");
            store.finish(claim).await
        }
    };
    if let Err(error) = settled {
        tracing::warn!(error = %format!("{error:#}"), kind, %actor, "could not settle delivery");
    }
}

async fn attempt<C: Claim>(delivery: &dyn Delivery<C>, claim: &C) -> Result<()> {
    tokio::time::timeout(ATTEMPT_TIMEOUT, delivery.attempt(claim))
        .await
        .with_context(|| format!("{} attempt timed out", C::KIND))?
}

async fn retry<C: Claim>(store: &dyn DueStore<C>, claim: &C) -> Result<()> {
    let delay = FIRST_RETRY_DELAY * 2_u32.pow(claim.retry_count());
    let delay_ms = i64::try_from(delay.as_millis())?;
    store.retry(claim, now_ms()? + delay_ms).await
}

pub(super) fn now_ms() -> Result<i64> {
    i64::try_from(crate::clock::SystemClock.now_ms()?).context("scheduler clock overflow")
}
