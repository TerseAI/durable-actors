use std::time::Duration;

use anyhow::{Context, Result};
use futures_util::StreamExt;
use k8s_openapi::api::core::v1::Pod;
use kube::{
    Api, ResourceExt,
    runtime::{
        WatchStreamExt,
        reflector::{self, Store, store::Writer},
        watcher,
    },
};
use tokio::sync::watch;
use tokio_util::task::AbortOnDropHandle;

const FIRST_LISTING: Duration = Duration::from_secs(10);

pub(crate) struct SandboxdPods {
    observed: Store<Pod>,
    changes: watch::Receiver<()>,
    _watch: AbortOnDropHandle<()>,
}

impl SandboxdPods {
    pub async fn connect(namespace: &str, selector: String) -> Result<Self> {
        let client = kube::Client::try_default().await?;
        let (observed, writer) = reflector::store();
        let (changed, changes) = watch::channel(());
        let pods = Api::namespaced(client, namespace);
        let watch = tokio::spawn(observe(pods, selector, writer, changed));
        Ok(Self {
            observed,
            changes,
            _watch: AbortOnDropHandle::new(watch),
        })
    }

    pub fn changes(&self) -> watch::Receiver<()> {
        self.changes.clone()
    }

    pub async fn addresses(&self) -> Result<Vec<String>> {
        Ok(self
            .pods()
            .await?
            .iter()
            .filter_map(|pod| address(pod))
            .collect())
    }

    /// Every sandboxd pod on `node` in any phase, with the address of those running.
    pub async fn on_node(&self, node: &str) -> Result<Vec<Option<String>>> {
        Ok(self
            .pods()
            .await?
            .iter()
            .filter(|pod| node_of(pod) == Some(node))
            .map(|pod| address(pod))
            .collect())
    }

    async fn pods(&self) -> Result<Vec<std::sync::Arc<Pod>>> {
        tokio::time::timeout(FIRST_LISTING, self.observed.wait_until_ready())
            .await
            .context("sandboxd daemons not listed yet")??;
        Ok(self.observed.state())
    }
}

async fn observe(
    pods: Api<Pod>,
    selector: String,
    writer: Writer<Pod>,
    changed: watch::Sender<()>,
) {
    watcher(pods, watcher::Config::default().labels(&selector))
        .default_backoff()
        .modify(|pod| pod.managed_fields_mut().clear())
        .reflect(writer)
        .for_each(|event| {
            match event {
                Ok(_) => {
                    changed.send_replace(());
                }
                Err(error) => tracing::warn!(%error, "sandboxd pod watch failed"),
            }
            std::future::ready(())
        })
        .await;
}

fn node_of(pod: &Pod) -> Option<&str> {
    pod.spec.as_ref()?.node_name.as_deref()
}

pub(super) fn address(pod: &Pod) -> Option<String> {
    let status = pod.status.as_ref()?;
    let running = status.phase.as_deref() == Some("Running");
    running.then(|| status.pod_ip.clone())?
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/firecracker/sandboxd_pods.rs"]
mod tests;
