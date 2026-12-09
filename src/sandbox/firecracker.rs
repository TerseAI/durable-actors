//! Actor hosts in Firecracker VMs on the cluster's Firecracker nodes. The control plane asks a
//! node's sandboxd for each actor's VM, preferring the node that ran the actor last, whose disk may
//! still hold its database.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use async_trait::async_trait;

use super::{
    CreateSpareRequest, SpareHandle,
    remote::{RemoteSandboxProvider, SandboxCluster},
    secrets::SecretResolver,
};

mod api;
#[cfg(target_os = "linux")]
pub mod guest;
pub mod sandboxd;
mod sandboxd_pods;
mod size;

use api::{CreateVm, Inventory};
use size::VmSize;

/// Where the control plane finds the daemons: the pods `sandboxd_selector` matches in `namespace`,
/// on `sandboxd_port`, and the token they accept.
#[derive(Clone)]
pub(crate) struct FirecrackerConfig {
    pub namespace: String,
    pub sandboxd_selector: String,
    pub sandboxd_port: u16,
    pub sandboxd_token: String,
}

pub(crate) async fn provider(
    config: FirecrackerConfig,
    secrets: Arc<dyn SecretResolver>,
    connections: super::connections::HostConnections,
) -> Result<RemoteSandboxProvider> {
    let fleet = Arc::new(Fleet::new(config).await?);
    RemoteSandboxProvider::new("firecracker", Arc::new(fleet), secrets, connections)
}

pub(crate) struct Fleet {
    http: reqwest::Client,
    pods: sandboxd_pods::SandboxdPods,
    config: FirecrackerConfig,
    view: Mutex<FleetView>,
    /// Held by the one survey running, which a burst's other placements wait for.
    surveying: tokio::sync::Mutex<()>,
    /// The daemons found by the last listing, which changes only as nodes come and go.
    hosts: tokio::sync::Mutex<Option<(Instant, HashSet<String>)>>,
}

/// Each sandboxd's free memory from the last survey, less the VMs placed since, so a burst costs one
/// survey of the fleet rather than one per VM.
#[derive(Default)]
struct FleetView {
    surveyed: Option<Instant>,
    daemons: HashMap<String, Inventory>,
}

const SURVEY_INTERVAL: Duration = Duration::from_secs(1);
/// A wake's path doesn't wait for the Kubernetes API each time.
const HOST_LISTING_INTERVAL: Duration = Duration::from_secs(30);

impl Fleet {
    pub async fn new(config: FirecrackerConfig) -> Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(1))
                .timeout(Duration::from_secs(120))
                .build()?,
            pods: sandboxd_pods::SandboxdPods::connect(
                &config.namespace,
                config.sandboxd_selector.clone(),
            )
            .await?,
            config,
            view: Mutex::default(),
            surveying: tokio::sync::Mutex::new(()),
            hosts: tokio::sync::Mutex::default(),
        })
    }

    /// Daemons that can fit `memory_mib`: the one on `node` first, then the emptiest. A stale view
    /// is used while it is surveyed again in the background; a placement waits for the survey only
    /// when there is no view yet or the stale one has no room.
    async fn candidates(
        self: &Arc<Self>,
        node: Option<&str>,
        memory_mib: u64,
    ) -> Result<Vec<String>> {
        let surveyed = self.view.lock().unwrap().surveyed;
        let stale = surveyed.is_none_or(|surveyed| surveyed.elapsed() > SURVEY_INTERVAL);
        let fits = self.fits(node, memory_mib);
        if !stale {
            return Ok(fits);
        }
        if fits.is_empty() {
            self.refresh(surveyed).await?;
            return Ok(self.fits(node, memory_mib));
        }
        let fleet = self.clone();
        tokio::spawn(async move {
            if let Err(error) = fleet.refresh(surveyed).await {
                tracing::warn!(error = %format!("{error:#}"), "Firecracker fleet not surveyed");
            }
        });
        Ok(fits)
    }

    fn fits(&self, node: Option<&str>, memory_mib: u64) -> Vec<String> {
        order(&self.view.lock().unwrap().daemons, node, memory_mib)
    }

    /// Surveys the fleet unless another survey replaced the view `seen` since.
    async fn refresh(&self, seen: Option<Instant>) -> Result<()> {
        let _surveying = self.surveying.lock().await;
        if self.view.lock().unwrap().surveyed != seen {
            return Ok(());
        }
        let daemons = self.survey().await?;
        *self.view.lock().unwrap() = FleetView {
            surveyed: Some(Instant::now()),
            daemons,
        };
        Ok(())
    }

    /// Every sandboxd's inventory; one that doesn't answer is left out.
    async fn survey(&self) -> Result<HashMap<String, Inventory>> {
        let daemons = self.daemons().await?;
        let surveyed = futures_util::future::join_all(
            daemons
                .iter()
                .map(|sandboxd| async move { (sandboxd.clone(), self.inventory(sandboxd).await) }),
        )
        .await;
        Ok(surveyed
            .into_iter()
            .filter_map(|(sandboxd, inventory)| match inventory {
                Ok(inventory) => Some((sandboxd, inventory)),
                Err(error) => {
                    tracing::warn!(error = %format!("{error:#}"), sandboxd, "sandboxd unavailable");
                    None
                }
            })
            .collect())
    }

    fn placed(&self, sandboxd: &str, memory_mib: u64, full: bool) {
        if let Some(inventory) = self.view.lock().unwrap().daemons.get_mut(sandboxd) {
            inventory.used_mib = match full {
                true => inventory.memory_mib,
                false => inventory.used_mib + memory_mib,
            };
        }
    }

    async fn daemons(&self) -> Result<HashSet<String>> {
        let mut hosts = self.hosts.lock().await;
        if let Some((listed, daemons)) = hosts.as_ref()
            && listed.elapsed() < HOST_LISTING_INTERVAL
        {
            return Ok(daemons.clone());
        }
        let daemons: HashSet<String> = self
            .pods
            .addresses()
            .await?
            .into_iter()
            .map(|address| format!("{address}:{}", self.config.sandboxd_port))
            .collect();
        *hosts = Some((Instant::now(), daemons.clone()));
        Ok(daemons)
    }

    async fn inventory(&self, sandboxd: &str) -> Result<Inventory> {
        Ok(self
            .http
            .get(format!("http://{sandboxd}/inventory"))
            .bearer_auth(&self.config.sandboxd_token)
            .timeout(Duration::from_secs(5))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }

    async fn create_on(
        &self,
        sandboxd: &str,
        request: &CreateVm,
    ) -> Result<SpareHandle, Placement> {
        let response = self
            .http
            .post(format!("http://{sandboxd}/vms"))
            .bearer_auth(&self.config.sandboxd_token)
            .json(request)
            .send()
            .await
            .map_err(|error| Placement::Unavailable(error.into()))?;
        let status = response.status();
        if matches!(
            status,
            reqwest::StatusCode::SERVICE_UNAVAILABLE | reqwest::StatusCode::INTERNAL_SERVER_ERROR
        ) {
            let reason = response.text().await.unwrap_or_default();
            return Err(Placement::Unavailable(anyhow::anyhow!(reason)));
        }
        if !status.is_success() {
            let reason = response.text().await.unwrap_or_default();
            return Err(Placement::Failed(anyhow::anyhow!(
                "sandboxd {sandboxd}: {status} {reason}"
            )));
        }
        response
            .json()
            .await
            .map_err(|error| Placement::Failed(error.into()))
    }
}

enum Placement {
    /// The sandboxd had no room, didn't answer or failed to start the VM: another may.
    Unavailable(anyhow::Error),
    Failed(anyhow::Error),
}

#[async_trait]
impl SandboxCluster for Arc<Fleet> {
    async fn create_spare(&self, request: &CreateSpareRequest) -> Result<SpareHandle> {
        let placement = request
            .placement
            .as_ref()
            .context("Firecracker VMs start for one actor; set the spare pool's idle count to 0")?;
        let memory_mib = u64::from(VmSize::of(&request.resources).memory_mib);
        let vm = CreateVm {
            name: request.name.clone(),
            actor: placement.actor.clone(),
            resources: request.resources.clone(),
            code: placement.code.clone(),
        };
        let mut last = anyhow::anyhow!("no sandboxd has room for the VM");
        for sandboxd in self
            .candidates(placement.node.as_deref(), memory_mib)
            .await?
        {
            self.placed(&sandboxd, memory_mib, false);
            match self.create_on(&sandboxd, &vm).await {
                Ok(spare) => {
                    return Ok(SpareHandle {
                        canonical_region: request.canonical_region.clone(),
                        ..spare
                    });
                }
                Err(Placement::Unavailable(error)) => {
                    tracing::warn!(error = %format!("{error:#}"), sandboxd, "sandboxd did not start the VM");
                    self.placed(&sandboxd, memory_mib, true);
                    self.retire_attempt(sandboxd, vm.name.clone());
                    last = error;
                }
                Err(Placement::Failed(error)) => return Err(error),
            }
        }
        Err(last)
    }

    fn starts_for_actors(&self) -> bool {
        true
    }

    async fn retire_spare(&self, spare: &SpareHandle) -> Result<()> {
        if spare.resource_id.is_empty() {
            // Its creation never answered, so the VM may be on any sandboxd.
            for sandboxd in self.daemons().await? {
                self.delete_vm(&sandboxd, &spare.name).await?;
            }
            return Ok(());
        }
        self.delete_vm(sandboxd_of(&spare.resource_id)?, &spare.name)
            .await
    }

    async fn stopped_spares(&self, spares: &[SpareHandle]) -> Result<Vec<String>> {
        let listed = self.daemons().await?;
        let daemons: HashSet<&str> = spares
            .iter()
            .map(|spare| sandboxd_of(&spare.resource_id))
            .collect::<Result<_>>()?;
        let running = futures_util::future::join_all(
            daemons
                .into_iter()
                .filter(|sandboxd| listed.contains(*sandboxd))
                .map(|sandboxd| async move { (sandboxd, self.inventory(sandboxd).await) }),
        )
        .await
        .into_iter()
        .filter_map(|(sandboxd, inventory)| match inventory {
            Ok(inventory) => Some((sandboxd, inventory.vms.into_iter().collect())),
            Err(error) => {
                tracing::warn!(error = %format!("{error:#}"), sandboxd, "sandboxd unavailable");
                None
            }
        })
        .collect();
        stopped(spares, &running)
    }
}

/// The spares their sandboxd no longer runs. VMs outlive a sandboxd that is gone or doesn't answer, so
/// only a sandboxd's own inventory says one of its VMs stopped.
fn stopped(
    spares: &[SpareHandle],
    running: &HashMap<&str, HashSet<String>>,
) -> Result<Vec<String>> {
    let mut stopped = Vec::new();
    for spare in spares {
        if running
            .get(sandboxd_of(&spare.resource_id)?)
            .is_some_and(|vms| !vms.contains(&spare.name))
        {
            stopped.push(spare.resource_id.clone());
        }
    }
    Ok(stopped)
}

impl Fleet {
    /// A create whose reply was lost may still have started the VM, which no handle would track.
    fn retire_attempt(self: &Arc<Self>, sandboxd: String, name: String) {
        let fleet = self.clone();
        tokio::spawn(async move {
            if let Err(error) = fleet.delete_vm(&sandboxd, &name).await {
                tracing::warn!(error = %format!("{error:#}"), sandboxd, "Firecracker VM of a failed start left to its sandboxd");
            }
        });
    }

    async fn delete_vm(&self, sandboxd: &str, name: &str) -> Result<()> {
        let response = self
            .http
            .delete(format!("http://{sandboxd}/vms/{name}"))
            .bearer_auth(&self.config.sandboxd_token)
            .send()
            .await?;
        if response.status() != reqwest::StatusCode::NOT_FOUND {
            response.error_for_status()?;
        }
        Ok(())
    }
}

/// Daemons with room for `memory_mib`, the one on `node` first, then by most free memory.
fn order(daemons: &HashMap<String, Inventory>, node: Option<&str>, memory_mib: u64) -> Vec<String> {
    let mut fits: Vec<(&String, &Inventory)> = daemons
        .iter()
        .filter(|(_, inventory)| inventory.free_mib() >= memory_mib)
        .collect();
    fits.sort_by_key(|(sandboxd, inventory)| {
        (
            std::cmp::Reverse(node.is_some_and(|node| inventory.node == node)),
            std::cmp::Reverse(inventory.free_mib()),
            (*sandboxd).clone(),
        )
    });
    fits.into_iter()
        .map(|(sandboxd, _)| sandboxd.clone())
        .collect()
}

/// A VM's resource ID is `<sandboxd address>/<VM name>`.
fn sandboxd_of(resource_id: &str) -> Result<&str> {
    resource_id
        .split_once('/')
        .map(|(sandboxd, _)| sandboxd)
        .context("Firecracker resource ID names no sandboxd")
}

#[cfg(test)]
#[path = "../../tests/unit/sandbox/firecracker/fleet.rs"]
mod tests;
