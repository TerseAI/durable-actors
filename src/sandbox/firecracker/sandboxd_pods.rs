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

    /// Every sandboxd that runs, those being deleted included: their VMs still serve.
    pub async fn running(&self) -> Result<Vec<Sandboxd>> {
        let pods = self
            .pods
            .list(&ListParams::default().labels(&self.selector))
            .await
            .context("list sandboxd daemons")?;
        Ok(pods.items.iter().filter_map(sandboxd).collect())
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Sandboxd {
    pub address: String,
    /// Its pod is being deleted, so it drains and takes no new VMs.
    pub leaving: bool,
}

pub(super) fn sandboxd(pod: &Pod) -> Option<Sandboxd> {
    let status = pod.status.as_ref()?;
    let running = status.phase.as_deref() == Some("Running");
    Some(Sandboxd {
        address: running.then(|| status.pod_ip.clone())??,
        leaving: pod.metadata.deletion_timestamp.is_some(),
    })
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/firecracker/sandboxd_pods.rs"]
mod tests;
