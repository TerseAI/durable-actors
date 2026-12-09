use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use anyhow::Result;
use tokio_util::sync::CancellationToken;

use super::{
    FirecrackerConfig, Fleet, api::PrepareSizes, caller_identity::Credentials, shared_snapshots,
    size::VmSize,
};
use crate::{
    control_plane::admin::{AdminRegistry, HostLaunchSpec},
    sandbox::{ResourceLimits, secrets::SecretResolver},
};

const MAX_SIZES: usize = 32;
const INTERVAL: Duration = Duration::from_secs(15);

pub(crate) async fn run(
    config: FirecrackerConfig,
    credentials: Arc<dyn Credentials>,
    registry: Arc<dyn AdminRegistry>,
    defaults: ResourceLimits,
    secrets: Arc<dyn SecretResolver>,
    stop: CancellationToken,
) {
    let fleet = match Fleet::new(config, credentials).await {
        Ok(fleet) => fleet,
        Err(error) => {
            return tracing::warn!(error = %format!("{error:#}"), "Firecracker sizes not prepared");
        }
    };
    let mut interval = tokio::time::interval(INTERVAL);
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            _ = interval.tick() => {}
        }
        let deployments = match registry.launch_specs().await {
            Ok(deployments) => deployments,
            Err(error) => {
                tracing::warn!(error = %format!("{error:#}"), "deployments not read");
                continue;
            }
        };
        if let Err(error) = prepare(&fleet, &deployments, &defaults).await {
            tracing::warn!(error = %format!("{error:#}"), "Firecracker sizes not prepared");
        }
        let shared = shared_snapshots::reconcile(&fleet, &deployments, &defaults, secrets.as_ref());
        if let Err(error) = shared.await {
            tracing::warn!(error = %format!("{error:#}"), "deployment snapshots not reconciled");
        }
    }
}

async fn prepare(
    fleet: &Fleet,
    deployments: &[HostLaunchSpec],
    defaults: &ResourceLimits,
) -> Result<()> {
    let sizes = deployments
        .iter()
        .map(|spec| spec.actor_resources(defaults))
        .collect();
    fleet.ask_all(most_used(sizes)).await
}

impl Fleet {
    async fn ask_all(&self, resources: Vec<ResourceLimits>) -> Result<()> {
        let body = bytes::Bytes::from(serde_json::to_vec(&PrepareSizes { resources })?);
        let daemons = self.daemons().await?;
        let requests = daemons
            .iter()
            .map(|sandboxd| self.request_sizes(sandboxd, body.clone()));
        futures_util::future::join_all(requests).await;
        Ok(())
    }

    async fn request_sizes(&self, sandboxd: &str, body: bytes::Bytes) {
        let sent = async {
            self.http
                .post(format!("http://{sandboxd}/size_snapshots"))
                .bearer_auth(self.credentials.current()?)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body)
                .send()
                .await?
                .error_for_status()?;
            anyhow::Ok(())
        };
        if let Err(error) = sent.await {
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
