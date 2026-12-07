//! Actor hosts in Firecracker VMs on bare-metal hosts. The control plane asks a host's agent for
//! each actor's VM, preferring the host that ran the actor last, whose disk may still hold its
//! database.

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

pub mod agent;
mod api;
pub(crate) mod capacity;
pub(crate) mod compute;
#[cfg(target_os = "linux")]
pub mod guest;
mod shape;

use api::{CreateVm, Inventory, RESUMED_HEADER};
use shape::VmShape;

/// Where the control plane finds the agents: every running host of the group, on `agent_port`,
/// and the token they accept.
#[derive(Clone)]
pub(crate) struct FirecrackerConfig {
    pub hosts: compute::HostGroup,
    pub agent_port: u16,
    pub agent_token: String,
    pub capacity: Option<capacity::CapacityConfig>,
}

pub(crate) fn provider(
    config: FirecrackerConfig,
    secrets: Arc<dyn SecretResolver>,
    connections: super::connections::HostConnections,
) -> Result<RemoteSandboxProvider> {
    let fleet = Arc::new(Fleet::new(config)?);
    RemoteSandboxProvider::new("firecracker", Arc::new(fleet), secrets, connections)
}

pub(crate) struct Fleet {
    http: reqwest::Client,
    compute: compute::Compute,
    config: FirecrackerConfig,
    view: Mutex<FleetView>,
    /// Held by the one survey running, which a burst's other placements wait for.
    surveying: tokio::sync::Mutex<()>,
    /// VMs just restored from their actor's snapshot, which the next assignment resumes.
    resumed: Mutex<HashSet<String>>,
    /// The agents found by the last host listing, which changes only as hosts come and go.
    hosts: tokio::sync::Mutex<Option<(Instant, HashSet<String>)>>,
}

/// Each agent's free memory from the last survey, less the VMs placed since, so a burst costs one
/// survey of the fleet rather than one per VM.
#[derive(Default)]
struct FleetView {
    surveyed: Option<Instant>,
    agents: HashMap<String, Inventory>,
}

const SURVEY_INTERVAL: Duration = Duration::from_secs(1);
/// Listing hosts is a Compute Engine call, too slow to make on a wake's path every second.
const HOST_LISTING_INTERVAL: Duration = Duration::from_secs(30);

impl Fleet {
    pub fn new(config: FirecrackerConfig) -> Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(1))
                .timeout(Duration::from_secs(120))
                .build()?,
            compute: compute::Compute::new(config.hosts.clone())?,
            config,
            view: Mutex::default(),
            surveying: tokio::sync::Mutex::new(()),
            resumed: Mutex::default(),
            hosts: tokio::sync::Mutex::default(),
        })
    }

    /// Agents that can fit `memory_mib`: the one on `node` first, then the emptiest. A stale view
    /// is used while it is surveyed again in the background; only the first placement waits.
    async fn candidates(
        self: &Arc<Self>,
        node: Option<&str>,
        memory_mib: u64,
    ) -> Result<Vec<String>> {
        let surveyed = self.view.lock().unwrap().surveyed;
        match surveyed {
            None => self.refresh(None).await?,
            Some(surveyed) if surveyed.elapsed() > SURVEY_INTERVAL => {
                let fleet = self.clone();
                tokio::spawn(async move {
                    if let Err(error) = fleet.refresh(Some(surveyed)).await {
                        tracing::warn!(error = %format!("{error:#}"), "Firecracker fleet not surveyed");
                    }
                });
            }
            Some(_) => {}
        }
        let view = self.view.lock().unwrap();
        Ok(order(&view.agents, node, memory_mib))
    }

    /// Surveys the fleet unless another survey replaced the view `seen` since.
    async fn refresh(&self, seen: Option<Instant>) -> Result<()> {
        let _surveying = self.surveying.lock().await;
        if self.view.lock().unwrap().surveyed != seen {
            return Ok(());
        }
        let agents = self.survey().await?;
        *self.view.lock().unwrap() = FleetView {
            surveyed: Some(Instant::now()),
            agents,
        };
        Ok(())
    }

    /// Every agent's inventory; one that doesn't answer is left out.
    pub async fn survey(&self) -> Result<HashMap<String, Inventory>> {
        let agents = self.agents().await?;
        let surveyed = futures_util::future::join_all(
            agents
                .iter()
                .map(|agent| async move { (agent.clone(), self.inventory(agent).await) }),
        )
        .await;
        Ok(surveyed
            .into_iter()
            .filter_map(|(agent, inventory)| match inventory {
                Ok(inventory) => Some((agent, inventory)),
                Err(error) => {
                    tracing::warn!(error = %format!("{error:#}"), agent, "Firecracker agent unavailable");
                    None
                }
            })
            .collect())
    }

    fn placed(&self, agent: &str, memory_mib: u64, full: bool) {
        if let Some(inventory) = self.view.lock().unwrap().agents.get_mut(agent) {
            inventory.used_mib = match full {
                true => inventory.memory_mib,
                false => inventory.used_mib + memory_mib,
            };
        }
    }

    async fn agents(&self) -> Result<HashSet<String>> {
        let mut hosts = self.hosts.lock().await;
        if let Some((listed, agents)) = hosts.as_ref()
            && listed.elapsed() < HOST_LISTING_INTERVAL
        {
            return Ok(agents.clone());
        }
        let agents: HashSet<String> = self
            .compute
            .hosts()
            .await
            .context("list Firecracker hosts")?
            .into_iter()
            .map(|host| format!("{}:{}", host.address, self.config.agent_port))
            .collect();
        *hosts = Some((Instant::now(), agents.clone()));
        Ok(agents)
    }

    async fn inventory(&self, agent: &str) -> Result<Inventory> {
        Ok(self
            .http
            .get(format!("http://{agent}/inventory"))
            .bearer_auth(&self.config.agent_token)
            .timeout(Duration::from_secs(5))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }

    pub async fn drain(&self, agent: &str, draining: bool) -> Result<()> {
        let url = format!("http://{agent}/drain");
        let request = match draining {
            true => self.http.post(url),
            false => self.http.delete(url),
        };
        request
            .bearer_auth(&self.config.agent_token)
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }

    async fn create_on(&self, agent: &str, request: &CreateVm) -> Result<SpareHandle, Placement> {
        let response = self
            .http
            .post(format!("http://{agent}/vms"))
            .bearer_auth(&self.config.agent_token)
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
                "Firecracker agent {agent}: {status} {reason}"
            )));
        }
        let resumed = response.headers().contains_key(RESUMED_HEADER);
        let spare: SpareHandle = response
            .json()
            .await
            .map_err(|error| Placement::Failed(error.into()))?;
        if resumed {
            self.resumed.lock().unwrap().insert(spare.name.clone());
        }
        Ok(spare)
    }
}

enum Placement {
    /// The agent had no room, didn't answer or failed to start the VM: another may.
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
        let memory_mib = u64::from(VmShape::of(&request.resources).memory_mib);
        let vm = CreateVm {
            name: request.name.clone(),
            actor: placement.actor.clone(),
            resources: request.resources.clone(),
        };
        let mut last = anyhow::anyhow!("no Firecracker agent has room for the VM");
        for agent in self
            .candidates(placement.node.as_deref(), memory_mib)
            .await?
        {
            self.placed(&agent, memory_mib, false);
            match self.create_on(&agent, &vm).await {
                Ok(spare) => {
                    return Ok(SpareHandle {
                        canonical_region: request.canonical_region.clone(),
                        ..spare
                    });
                }
                Err(Placement::Unavailable(error)) => {
                    tracing::warn!(error = %format!("{error:#}"), agent, "Firecracker agent did not start the VM");
                    self.placed(&agent, memory_mib, true);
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

    fn resumed(&self, spare: &SpareHandle) -> bool {
        self.resumed.lock().unwrap().remove(&spare.name)
    }

    async fn retire_spare(&self, spare: &SpareHandle) -> Result<()> {
        let agent = agent_of(&spare.resource_id)?;
        let response = self
            .http
            .delete(format!("http://{agent}/vms/{}", spare.name))
            .bearer_auth(&self.config.agent_token)
            .send()
            .await?;
        if response.status() != reqwest::StatusCode::NOT_FOUND {
            response.error_for_status()?;
        }
        Ok(())
    }

    async fn stopped_spares(&self, spares: &[SpareHandle]) -> Result<Vec<String>> {
        let agents = self.agents().await?;
        let mut running = HashMap::<&str, Option<HashSet<String>>>::new();
        let mut stopped = Vec::new();
        for spare in spares {
            let agent = agent_of(&spare.resource_id)?;
            if !running.contains_key(agent) {
                let vms = match agents.contains(agent) {
                    true => match self.inventory(agent).await {
                        Ok(inventory) => Some(inventory.vms.into_iter().collect()),
                        Err(error) => {
                            tracing::warn!(error = %format!("{error:#}"), agent, "Firecracker agent unavailable");
                            continue;
                        }
                    },
                    // The agent is gone, and its VMs with it.
                    false => None,
                };
                running.insert(agent, vms);
            }
            if !running[agent]
                .as_ref()
                .is_some_and(|vms| vms.contains(&spare.name))
            {
                stopped.push(spare.resource_id.clone());
            }
        }
        Ok(stopped)
    }
}

/// Agents with room for `memory_mib`, the one on `node` first, then by most free memory.
fn order(agents: &HashMap<String, Inventory>, node: Option<&str>, memory_mib: u64) -> Vec<String> {
    let mut fits: Vec<(&String, &Inventory)> = agents
        .iter()
        .filter(|(_, inventory)| inventory.free_mib() >= memory_mib)
        .collect();
    fits.sort_by_key(|(agent, inventory)| {
        (
            std::cmp::Reverse(node.is_some_and(|node| inventory.node == node)),
            std::cmp::Reverse(inventory.free_mib()),
            (*agent).clone(),
        )
    });
    fits.into_iter().map(|(agent, _)| agent.clone()).collect()
}

/// A VM's resource ID is `<agent address>/<VM name>`.
fn agent_of(resource_id: &str) -> Result<&str> {
    resource_id
        .split_once('/')
        .map(|(agent, _)| agent)
        .context("Firecracker resource ID names no agent")
}

#[cfg(test)]
#[path = "../../tests/unit/sandbox/firecracker/fleet.rs"]
mod tests;
