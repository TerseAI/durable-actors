//! One placeholder pod per node: the cluster autoscaler adds a node for each pod that fits nowhere.

use anyhow::{Context, Result};
use async_trait::async_trait;
use k8s_openapi::api::{apps::v1::Deployment, core::v1::Pod};
use kube::{
    Api, ResourceExt,
    api::{ListParams, Patch, PatchParams},
};
use serde_json::json;

use super::capacity::Nodes;

/// A shrinking ReplicaSet deletes the pod with the lowest deletion cost first.
const DELETION_COST: &str = "controller.kubernetes.io/pod-deletion-cost";

pub(super) struct Placeholders {
    deployments: Api<Deployment>,
    pods: Api<Pod>,
    deployment: String,
}

impl Placeholders {
    pub async fn connect(namespace: &str, deployment: String) -> Result<Self> {
        let client = kube::Client::try_default().await?;
        Ok(Self {
            deployments: Api::namespaced(client.clone(), namespace),
            pods: Api::namespaced(client, namespace),
            deployment,
        })
    }

    async fn on_node(&self, node: &str) -> Result<Vec<Pod>> {
        let scale = self.deployments.get_scale(&self.deployment).await?;
        let selector = scale
            .status
            .and_then(|status| status.selector)
            .context("the placeholder Deployment has no selector")?;
        let pods = ListParams::default()
            .labels(&selector)
            .fields(&format!("spec.nodeName={node}"));
        Ok(self.pods.list(&pods).await?.items)
    }
}

#[async_trait]
impl Nodes for Placeholders {
    async fn target(&self) -> Result<u32> {
        let scale = self
            .deployments
            .get_scale(&self.deployment)
            .await
            .context("read the placeholder Deployment's scale")?;
        let replicas = scale.spec.and_then(|spec| spec.replicas).unwrap_or(0);
        Ok(replicas.max(0) as u32)
    }

    async fn resize(&self, nodes: u32) -> Result<()> {
        let scale = Patch::Merge(json!({ "spec": { "replicas": nodes } }));
        self.deployments
            .patch_scale(&self.deployment, &PatchParams::default(), &scale)
            .await
            .context("scale the placeholder Deployment")?;
        Ok(())
    }

    async fn release(&self, node: &str) -> Result<()> {
        let first_to_go = Patch::Merge(json!({
            "metadata": { "annotations": { DELETION_COST: "-1" } }
        }));
        for pod in self.on_node(node).await? {
            self.pods
                .patch(&pod.name_any(), &PatchParams::default(), &first_to_go)
                .await
                .context("mark the node's placeholder pod")?;
        }
        Ok(())
    }

    async fn holds(&self, node: &str) -> Result<bool> {
        let pods = self.on_node(node).await?;
        Ok(pods
            .iter()
            .any(|pod| pod.metadata.deletion_timestamp.is_none()))
    }
}
