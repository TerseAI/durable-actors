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

    pub async fn addresses(&self) -> Result<Vec<String>> {
        let pods = self
            .pods
            .list(&ListParams::default().labels(&self.selector))
            .await
            .context("list sandboxd daemons")?;
        Ok(pods.items.iter().filter_map(address).collect())
    }

    /// Every sandboxd pod on `node` in any phase, with the address of those running.
    pub async fn on_node(&self, node: &str) -> Result<Vec<Option<String>>> {
        let pods = self
            .pods
            .list(
                &ListParams::default()
                    .labels(&self.selector)
                    .fields(&format!("spec.nodeName={node}")),
            )
            .await
            .context("list a node's sandboxd daemons")?;
        Ok(pods.items.iter().map(address).collect())
    }
}

pub(super) fn address(pod: &Pod) -> Option<String> {
    let status = pod.status.as_ref()?;
    let running = status.phase.as_deref() == Some("Running");
    running.then(|| status.pod_ip.clone())?
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/firecracker/sandboxd_pods.rs"]
mod tests;
