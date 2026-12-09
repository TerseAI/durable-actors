//! Finds the nodes' daemons: the running pods of the sandboxd DaemonSet, one on each Firecracker node.

use anyhow::{Context, Result};
use k8s_openapi::api::core::v1::Pod;
use kube::{Api, api::ListParams};

pub(crate) struct SandboxdPods {
    pods: Api<Pod>,
    selector: String,
}

impl SandboxdPods {
    pub async fn connect(namespace: &str, selector: String) -> Result<Self> {
        let client = kube::Client::try_default().await?;
        Ok(Self {
            pods: Api::namespaced(client, namespace),
            selector,
        })
    }

    /// The address of every sandboxd that runs.
    pub async fn addresses(&self) -> Result<Vec<String>> {
        let pods = self
            .pods
            .list(&ListParams::default().labels(&self.selector))
            .await
            .context("list sandboxd daemons")?;
        Ok(pods.items.iter().filter_map(address).collect())
    }
}

pub(super) fn address(pod: &Pod) -> Option<String> {
    let status = pod.status.as_ref()?;
    let running = status.phase.as_deref() == Some("Running");
    let leaving = pod.metadata.deletion_timestamp.is_some();
    (running && !leaving).then(|| status.pod_ip.clone())?
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/firecracker/sandboxd_pods.rs"]
mod tests;
