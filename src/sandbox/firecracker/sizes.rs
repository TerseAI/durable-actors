use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use backon::{ExponentialBuilder, Retryable};
use tokio_util::sync::CancellationToken;

use super::{Fleet, api::PrepareSizes, size::VmSize};
use crate::{control_plane::admin::AdminRegistry, sandbox::ResourceLimits};

const MAX_SIZES: usize = 32;

/// Each sandboxd that joins, on a new node or restarted, gets the sizes deployments use most, so
/// its first VMs do not each build their size snapshot.
pub(super) async fn prepare_joining(
    fleet: Arc<Fleet>,
    registry: Arc<dyn AdminRegistry>,
    defaults: ResourceLimits,
    stop: CancellationToken,
) {
    let mut changes = fleet.pods.changes();
    let mut prepared = HashSet::new();
    loop {
        if let Ok(daemons) = fleet.daemons().await {
            prepared.retain(|sandboxd| daemons.contains(sandboxd));
            let joined: HashSet<String> = daemons.difference(&prepared).cloned().collect();
            if !joined.is_empty() {
                match registry.launch_specs().await {
                    Ok(deployments) => {
                        let sizes = deployments
                            .iter()
                            .map(|spec| spec.actor_resources(&defaults))
                            .collect();
                        fleet.prepare_sizes_on(&joined, most_used(sizes)).await;
                        prepared.extend(joined);
                    }
                    Err(error) => {
                        tracing::warn!(error = %format!("{error:#}"), "deployments not read");
                    }
                }
            }
        }
        tokio::select! {
            () = stop.cancelled() => return,
            changed = changes.changed() => if changed.is_err() { return },
        }
    }
}

impl Fleet {
    pub(super) async fn prepare_sizes_everywhere(&self, resources: Vec<ResourceLimits>) {
        match self.daemons().await {
            Ok(daemons) => self.prepare_sizes_on(&daemons, resources).await,
            Err(error) => {
                tracing::warn!(error = %format!("{error:#}"), "Firecracker sizes not prepared");
            }
        }
    }

    async fn prepare_sizes_on(&self, daemons: &HashSet<String>, resources: Vec<ResourceLimits>) {
        let body = match serde_json::to_vec(&PrepareSizes { resources }) {
            Ok(body) => bytes::Bytes::from(body),
            Err(error) => return tracing::warn!(%error, "Firecracker sizes not encoded"),
        };
        let requests = daemons
            .iter()
            .map(|sandboxd| self.request_sizes(sandboxd, body.clone()));
        futures_util::future::join_all(requests).await;
    }

    /// Retried, as a sandboxd's pod runs a little before it listens.
    async fn request_sizes(&self, sandboxd: &str, body: bytes::Bytes) {
        let send = || async {
            self.http
                .post(format!("http://{sandboxd}/size_snapshots"))
                .bearer_auth(self.credentials.current()?)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body.clone())
                .send()
                .await?
                .error_for_status()?;
            anyhow::Ok(())
        };
        let retries = ExponentialBuilder::new()
            .with_min_delay(Duration::from_millis(500))
            .with_max_delay(Duration::from_secs(5))
            .with_max_times(6);
        if let Err(error) = send.retry(retries).await {
            tracing::warn!(error = %format!("{error:#}"), sandboxd, "sandboxd not asked for sizes");
        }
    }
}

fn most_used(deployments: Vec<Vec<ResourceLimits>>) -> Vec<ResourceLimits> {
    let mut uses: HashMap<Snapshot, (usize, ResourceLimits)> = HashMap::new();
    for sizes in deployments {
        let mut seen = HashSet::new();
        for size in sizes {
            if seen.insert(snapshot(&size)) {
                uses.entry(snapshot(&size)).or_insert((0, size)).0 += 1;
            }
        }
    }
    let mut sizes: Vec<_> = uses.into_iter().collect();
    sizes.sort_by(|(a, (a_uses, _)), (b, (b_uses, _))| b_uses.cmp(a_uses).then_with(|| a.cmp(b)));
    sizes.truncate(MAX_SIZES);
    sizes.into_iter().map(|(_, (_, size))| size).collect()
}

type Snapshot = (u32, Option<u32>);

/// Without a CPU limit a VM gets the node's vCPUs, so only its memory picks its size snapshot.
fn snapshot(size: &ResourceLimits) -> Snapshot {
    let vm = VmSize::of(size);
    (vm.memory_mib, size.cpu_limit_millis.map(|_| vm.vcpus))
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/firecracker/sizes.rs"]
mod tests;
