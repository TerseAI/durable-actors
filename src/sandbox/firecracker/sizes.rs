//! Has every node's agent build the templates of the VM sizes deployments use before their actors
//! wake there: a deployment's sizes as it is registered, and the sizes of all current deployments
//! on each agent the pool manager meets.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use anyhow::Result;
use async_trait::async_trait;
use tokio_util::sync::CancellationToken;

use super::{FirecrackerConfig, Fleet, api::PrepareTemplates};
use crate::{control_plane::ActorJwtIssuer, sandbox::ResourceLimits};

/// A deployment whose actors ask for more sizes has the rest built at their first wakes.
const MAX_SIZES_PER_DEPLOYMENT: usize = 8;
/// The sizes an agent that starts is asked for, those most deployments use first.
const MAX_SIZES_PER_AGENT: usize = 32;
const MEET_INTERVAL: Duration = Duration::from_secs(30);

/// Where the pool manager learns the sizes of current deployments.
#[async_trait]
pub(crate) trait DeploymentSizes: Send + Sync {
    /// Each current deployment's sizes, its default one first.
    async fn sizes(&self) -> Result<Vec<Vec<ResourceLimits>>>;
}

impl Fleet {
    /// Asks every agent, in the background, to build the templates of a deployment's sizes.
    pub(crate) fn prepare_templates(self: &Arc<Self>, mut sizes: Vec<ResourceLimits>) {
        sizes.truncate(MAX_SIZES_PER_DEPLOYMENT);
        let fleet = self.clone();
        tokio::spawn(async move {
            let agents = match fleet.agents().await {
                Ok(agents) => agents,
                Err(error) => {
                    return tracing::warn!(error = %format!("{error:#}"), "templates not requested");
                }
            };
            let sizes = &sizes;
            let requested = agents
                .keys()
                .map(|agent| fleet.request_templates(agent, sizes));
            futures_util::future::join_all(requested).await;
        });
    }

    /// Whether `agent` took the request.
    async fn request_templates(&self, agent: &str, sizes: &[ResourceLimits]) -> bool {
        let request = PrepareTemplates {
            resources: sizes.to_vec(),
        };
        let sent = async {
            let body = serde_json::to_vec(&request)?;
            let response = self
                .call(agent, reqwest::Method::POST, "/templates", body)
                .await?;
            response.error_for_status()?;
            anyhow::Ok(())
        };
        match sent.await {
            Ok(()) => true,
            Err(error) => {
                tracing::warn!(event = "firecracker_templates_not_requested", agent,
                    error = %format!("{error:#}"), "Firecracker agent not asked for templates");
                false
            }
        }
    }
}

/// Runs in the pool manager until `stop`: each agent it has not met is asked for the templates of
/// the current deployments' sizes once it answers.
pub(crate) async fn run(
    config: FirecrackerConfig,
    issuer: ActorJwtIssuer,
    deployments: Arc<dyn DeploymentSizes>,
    stop: CancellationToken,
) {
    let fleet = match Fleet::new(config, issuer).await {
        Ok(fleet) => fleet,
        Err(error) => {
            return tracing::warn!(error = %format!("{error:#}"), "Firecracker templates not prepared");
        }
    };
    let mut met = HashSet::new();
    let mut interval = tokio::time::interval(MEET_INTERVAL);
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            _ = interval.tick() => {}
        }
        if let Err(error) = meet(&fleet, deployments.as_ref(), &mut met).await {
            tracing::warn!(error = %format!("{error:#}"), "Firecracker agents not met");
        }
    }
}

/// `met` holds the pod UIDs of the agents that took the request.
async fn meet(
    fleet: &Fleet,
    deployments: &dyn DeploymentSizes,
    met: &mut HashSet<String>,
) -> Result<()> {
    let agents = fleet.agents().await?;
    met.retain(|uid| agents.values().any(|agent| agent.uid == *uid));
    let unmet: Vec<_> = agents
        .iter()
        .filter(|(_, agent)| !met.contains(&agent.uid))
        .collect();
    if unmet.is_empty() {
        return Ok(());
    }
    let sizes = most_used(deployments.sizes().await?);
    let requested = unmet.into_iter().map(|(address, agent)| {
        let sizes = &sizes;
        async move {
            fleet
                .request_templates(address, sizes)
                .await
                .then(|| agent.uid.clone())
        }
    });
    met.extend(
        futures_util::future::join_all(requested)
            .await
            .into_iter()
            .flatten(),
    );
    Ok(())
}

/// The sizes of all deployments, each counted once per deployment, those most use first.
fn most_used(deployments: Vec<Vec<ResourceLimits>>) -> Vec<ResourceLimits> {
    let mut uses: HashMap<ResourceLimits, usize> = HashMap::new();
    for sizes in deployments {
        for size in sizes.into_iter().take(MAX_SIZES_PER_DEPLOYMENT) {
            *uses.entry(size).or_default() += 1;
        }
    }
    let mut sizes: Vec<_> = uses.into_iter().collect();
    sizes.sort_by(|(a, a_uses), (b, b_uses)| b_uses.cmp(a_uses).then_with(|| key(a).cmp(&key(b))));
    sizes.truncate(MAX_SIZES_PER_AGENT);
    sizes.into_iter().map(|(size, _)| size).collect()
}

fn key(size: &ResourceLimits) -> (u32, Option<u32>, u32, Option<u32>) {
    (
        size.memory_mib,
        size.memory_limit_mib,
        size.cpu_millis,
        size.cpu_limit_millis,
    )
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/firecracker/sizes.rs"]
mod tests;
