//! Finds the nodes' agents: the running pods of the agent DaemonSet, one on each Firecracker node.

use anyhow::{Context, Result};
use async_trait::async_trait;
use k8s_openapi::api::core::v1::Pod;
use kube::{Api, api::ListParams};

use super::identity::ClusterKeySet;

/// Where the control plane learns which agents run.
#[async_trait]
pub(crate) trait AgentListing: Send + Sync {
    /// Every agent that runs, those being deleted included: their VMs still serve.
    async fn running(&self) -> Result<Vec<Agent>>;
}

pub(crate) struct AgentPods {
    pods: Api<Pod>,
    selector: String,
}

impl AgentPods {
    pub async fn connect(namespace: &str, selector: String) -> Result<Self> {
        let client = kube::Client::try_default().await?;
        Ok(Self {
            pods: Api::namespaced(client, namespace),
            selector,
        })
    }

    /// The keys the cluster signs its pods' service-account tokens with.
    pub fn token_keys(&self) -> ClusterKeySet {
        ClusterKeySet::of(self.pods.clone().into_client())
    }
}

#[async_trait]
impl AgentListing for AgentPods {
    async fn running(&self) -> Result<Vec<Agent>> {
        let pods = self
            .pods
            .list(&ListParams::default().labels(&self.selector))
            .await
            .context("list Firecracker agents")?;
        Ok(pods.items.iter().filter_map(agent).collect())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Agent {
    /// The pod's name and UID, which the service-account token it shows names.
    pub name: String,
    pub uid: String,
    pub address: String,
    /// The Kubernetes node the agent runs on, which its tickets name.
    pub node: String,
    /// Its pod is being deleted, so it drains and takes no new VMs.
    pub leaving: bool,
}

pub(super) fn agent(pod: &Pod) -> Option<Agent> {
    let status = pod.status.as_ref()?;
    let running = status.phase.as_deref() == Some("Running");
    Some(Agent {
        name: pod.metadata.name.clone()?,
        uid: pod.metadata.uid.clone()?,
        address: running.then(|| status.pod_ip.clone())??,
        node: pod.spec.as_ref()?.node_name.clone()?,
        leaving: pod.metadata.deletion_timestamp.is_some(),
    })
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/firecracker/agents.rs"]
mod tests;
