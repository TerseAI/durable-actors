use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use anyhow::Result;
use async_trait::async_trait;
use bytes::Bytes;
use tokio_util::sync::CancellationToken;

use super::{
    FirecrackerConfig, Fleet, api::PrepareSizes, caller_identity::Credentials, size::VmSize,
};
use crate::sandbox::ResourceLimits;

const MAX_SIZES_PER_DEPLOYMENT: usize = 8;
const MAX_SIZES_PER_SANDBOXD: usize = 32;
const INTERVAL: Duration = Duration::from_secs(30);

#[async_trait]
pub(crate) trait DeploymentSizes: Send + Sync {
    async fn sizes(&self) -> Result<Vec<Vec<ResourceLimits>>>;
}

pub(crate) async fn run(
    config: FirecrackerConfig,
    credentials: Arc<dyn Credentials>,
    deployments: Arc<dyn DeploymentSizes>,
    stop: CancellationToken,
) {
    let fleet = match Fleet::new(config, credentials).await {
        Ok(fleet) => fleet,
        Err(error) => {
            return tracing::warn!(error = %format!("{error:#}"), "Firecracker sizes not prepared");
        }
    };
    let mut asked = HashSet::new();
    let mut interval = tokio::time::interval(INTERVAL);
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            _ = interval.tick() => {}
        }
        if let Err(error) = ask_started(&fleet, deployments.as_ref(), &mut asked).await {
            tracing::warn!(error = %format!("{error:#}"), "Firecracker sizes not prepared");
        }
    }
}

impl Fleet {
    pub(super) fn prepare_sizes_everywhere(self: &Arc<Self>, sizes: Vec<ResourceLimits>) {
        let sizes = distinct(sizes);
        let fleet = self.clone();
        tokio::spawn(async move {
            let asked = async {
                let body = body(sizes)?;
                let daemons = fleet.daemons().await?;
                let requests = daemons
                    .iter()
                    .map(|sandboxd| fleet.request_sizes(sandboxd, body.clone()));
                futures_util::future::join_all(requests).await;
                anyhow::Ok(())
            };
            if let Err(error) = asked.await {
                tracing::warn!(error = %format!("{error:#}"), "Firecracker sizes not prepared");
            }
        });
    }

    async fn request_sizes(&self, sandboxd: &str, body: Bytes) -> bool {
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
        match sent.await {
            Ok(()) => true,
            Err(error) => {
                tracing::warn!(error = %format!("{error:#}"), sandboxd, "sandboxd not asked for sizes");
                false
            }
        }
    }
}

async fn ask_started(
    fleet: &Fleet,
    deployments: &dyn DeploymentSizes,
    asked: &mut HashSet<String>,
) -> Result<()> {
    let daemons = fleet.survey().await?;
    asked.retain(|instance| daemons.values().any(|daemon| daemon.instance == *instance));
    let started: Vec<_> = daemons
        .iter()
        .filter(|(_, daemon)| !asked.contains(&daemon.instance))
        .collect();
    if started.is_empty() {
        return Ok(());
    }
    let body = body(most_used(deployments.sizes().await?))?;
    let requests = started.into_iter().map(|(sandboxd, daemon)| {
        let body = body.clone();
        async move {
            fleet
                .request_sizes(sandboxd, body)
                .await
                .then(|| daemon.instance.clone())
        }
    });
    asked.extend(
        futures_util::future::join_all(requests)
            .await
            .into_iter()
            .flatten(),
    );
    Ok(())
}

fn body(resources: Vec<ResourceLimits>) -> Result<Bytes> {
    Ok(serde_json::to_vec(&PrepareSizes { resources })?.into())
}

fn most_used(deployments: Vec<Vec<ResourceLimits>>) -> Vec<ResourceLimits> {
    let mut uses: HashMap<Snapshot, (usize, ResourceLimits)> = HashMap::new();
    for size in deployments.into_iter().flat_map(distinct) {
        uses.entry(snapshot(&size)).or_insert((0, size)).0 += 1;
    }
    let mut sizes: Vec<_> = uses.into_iter().collect();
    sizes.sort_by(|(a, (a_uses, _)), (b, (b_uses, _))| b_uses.cmp(a_uses).then_with(|| a.cmp(b)));
    sizes.truncate(MAX_SIZES_PER_SANDBOXD);
    sizes.into_iter().map(|(_, (_, size))| size).collect()
}

fn distinct(sizes: Vec<ResourceLimits>) -> Vec<ResourceLimits> {
    let mut seen = HashSet::new();
    sizes
        .into_iter()
        .filter(|size| seen.insert(snapshot(size)))
        .take(MAX_SIZES_PER_DEPLOYMENT)
        .collect()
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
