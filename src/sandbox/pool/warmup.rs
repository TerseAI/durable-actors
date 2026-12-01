use std::{collections::HashMap, time::Instant};

use super::*;

type Counts = HashMap<(String, String), i64>;

impl SparePool {
    pub(super) async fn warm_up(
        self: Arc<Self>,
        registry: Arc<dyn AdminRegistry>,
        stop: CancellationToken,
    ) {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        while !self.serving_ready() {
            tokio::select! {
                () = stop.cancelled() => return,
                _ = interval.tick() => {},
            }
            let remaining = WARMUP_LIMIT.saturating_sub(self.started.elapsed());
            match tokio::time::timeout(remaining, self.note_warmth(registry.as_ref())).await {
                Ok(result) => report(result),
                Err(_) => {
                    warn!(
                        event = "spare_pool_warmup_timeout",
                        "serving before spare pools are warm"
                    );
                    self.warm_at.get_or_init(Instant::now);
                }
            }
        }
    }

    /// Whether spares for replaced images may retire: only once the current pools have been warm
    /// for `STALE_GRACE`, so replicas still on the old images keep claiming them meanwhile.
    pub(super) async fn stale_retirable(&self, targets: &[Target]) -> Result<bool> {
        if let Some(warm_at) = self.warm_at.get() {
            return Ok(warm_at.elapsed() >= STALE_GRACE);
        }
        if warm(targets, &self.store.counts().await?) {
            self.warm_at.get_or_init(Instant::now);
        }
        Ok(false)
    }

    /// A replica waits only while a rollout replaces the pools; a drained pool alone never holds it.
    async fn note_warmth(&self, registry: &dyn AdminRegistry) -> Result<()> {
        let targets = self.targets(registry).await?;
        let counts = self.store.counts().await?;
        if warm(&targets, &counts) || !replacing(&targets, &counts) {
            info!(
                event = "spare_pool_warm",
                waited_ms = self.started.elapsed().as_millis() as u64,
                "spare pools are warm"
            );
            self.warm_at.get_or_init(Instant::now);
        }
        Ok(())
    }
}

// Claims keep a busy pool slightly below its target, so 90% counts as warm.
fn warm(targets: &[Target], counts: &Counts) -> bool {
    targets.iter().all(|target| {
        let ready = counts
            .get(&(target.key.clone(), "ready".to_owned()))
            .copied()
            .unwrap_or(0);
        ready >= i64::from(target.tier.idle - target.tier.idle / 10)
    })
}

fn replacing(targets: &[Target], counts: &Counts) -> bool {
    counts
        .keys()
        .any(|(key, status)| status == "ready" && !targets.iter().any(|target| &target.key == key))
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/pool_warmup.rs"]
mod tests;
