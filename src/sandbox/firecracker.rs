//! Actor hosts in Firecracker VMs on the cluster's Firecracker nodes. The control plane asks a
//! node's agent for each actor's VM, preferring the node that ran the actor last, whose disk may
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

pub mod agent;
mod agents;
mod api;
pub(crate) mod capacity;
#[cfg(target_os = "linux")]
pub mod guest;
mod placeholders;
mod shape;

use api::{CreateVm, Drain, Inventory};
use shape::VmShape;

/// Where the control plane finds the agents: the pods `agent_selector` matches in `namespace`,
/// on `agent_port`, and the token they accept.
#[derive(Clone)]
pub(crate) struct FirecrackerConfig {
    pub namespace: String,
    pub agent_selector: String,
    pub agent_port: u16,
    pub agent_token: String,
    /// Set where the pool manager sizes the node pool.
    pub capacity: Option<capacity::CapacityConfig>,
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
    pods: agents::AgentPods,
    config: FirecrackerConfig,
    view: Mutex<FleetView>,
    /// Held by the one survey running, which a burst's other placements wait for.
    surveying: tokio::sync::Mutex<()>,
    /// The agents found by the last listing, which changes only as nodes come and go, and whether
    /// each is leaving.
    hosts: tokio::sync::Mutex<Option<(Instant, HashMap<String, bool>)>>,
}

/// Each agent's free memory from the last survey, less the VMs placed since, so a burst costs one
/// survey of the fleet rather than one per VM.
#[derive(Default)]
struct FleetView {
    surveyed: Option<Instant>,
    agents: HashMap<String, Inventory>,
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
            pods: agents::AgentPods::connect(&config.namespace, config.agent_selector.clone())
                .await?,
            config,
            view: Mutex::default(),
            surveying: tokio::sync::Mutex::new(()),
            hosts: tokio::sync::Mutex::default(),
        })
    }

    /// Agents that can fit `memory_mib`: the one on `node` first, then the emptiest. A stale view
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
        order(&self.view.lock().unwrap().agents, node, memory_mib)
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
    async fn survey(&self) -> Result<HashMap<String, Inventory>> {
        let agents = self.agents().await?;
        let surveyed = futures_util::future::join_all(agents.iter().map(|(agent, leaving)| {
            let inventory = self.inventory(agent);
            async move {
                let inventory = inventory.await;
                (
                    agent.clone(),
                    inventory.map(|inventory| inventory.leaving(*leaving)),
                )
            }
        }))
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

    async fn agents(&self) -> Result<HashMap<String, bool>> {
        let mut hosts = self.hosts.lock().await;
        if let Some((listed, agents)) = hosts.as_ref()
            && listed.elapsed() < HOST_LISTING_INTERVAL
        {
            return Ok(agents.clone());
        }
        let agents: HashMap<String, bool> = self
            .pods
            .running()
            .await?
            .into_iter()
            .map(|agent| {
                let address = format!("{}:{}", agent.address, self.config.agent_port);
                (address, agent.leaving)
            })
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
        if !status.is_success() {
            let reason = response.text().await.unwrap_or_default();
            return Err(declined(agent, status, reason));
        }
        response
            .json()
            .await
            .map_err(|error| Placement::Failed(error.into()))
    }
}

/// Why an agent that answered `status` started no VM: 503 says it is full or draining.
fn declined(agent: &str, status: reqwest::StatusCode, reason: String) -> Placement {
    match status {
        reqwest::StatusCode::SERVICE_UNAVAILABLE => {
            Placement::Unavailable(anyhow::Error::new(super::NoCapacity).context(reason))
        }
        reqwest::StatusCode::INTERNAL_SERVER_ERROR => {
            Placement::Unavailable(anyhow::anyhow!(reason))
        }
        _ => Placement::Failed(anyhow::anyhow!(
            "Firecracker agent {agent}: {status} {reason}"
        )),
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
            code: placement.code.clone(),
            secrets: placement.secrets.clone(),
        };
        let mut last = anyhow::Error::new(super::NoCapacity)
            .context("no Firecracker agent has room for the VM");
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

    fn retirement_proves_stop(&self) -> bool {
        true
    }

    async fn retire_spare(&self, spare: &SpareHandle) -> Result<()> {
        if spare.resource_id.is_empty() {
            // Its creation never answered, so the VM may be on any agent.
            for agent in self.agents().await?.keys() {
                self.delete_vm(agent, &spare.name).await?;
            }
            return Ok(());
        }
        self.delete_vm(agent_of(&spare.resource_id)?, &spare.name)
            .await
    }

    async fn stopped_spares(&self, spares: &[SpareHandle]) -> Result<Vec<String>> {
        let listed = self.agents().await?;
        let agents: HashSet<&str> = spares
            .iter()
            .map(|spare| agent_of(&spare.resource_id))
            .collect::<Result<_>>()?;
        let running = futures_util::future::join_all(
            agents
                .into_iter()
                .filter(|agent| listed.contains_key(*agent))
                .map(|agent| async move { (agent, self.inventory(agent).await) }),
        )
        .await
        .into_iter()
        .filter_map(|(agent, inventory)| match inventory {
            Ok(inventory) => Some((agent, inventory.vms.into_iter().collect())),
            Err(error) => {
                tracing::warn!(error = %format!("{error:#}"), agent, "Firecracker agent unavailable");
                None
            }
        })
        .collect();
        stopped(spares, &running)
    }
}

/// The spares their agent no longer runs. VMs outlive an agent that is gone or doesn't answer, so
/// only an agent's own inventory says one of its VMs stopped; a leaving agent still answers.
fn stopped(
    spares: &[SpareHandle],
    running: &HashMap<&str, HashSet<String>>,
) -> Result<Vec<String>> {
    let mut stopped = Vec::new();
    for spare in spares {
        if running
            .get(agent_of(&spare.resource_id)?)
            .is_some_and(|vms| !vms.contains(&spare.name))
        {
            stopped.push(spare.resource_id.clone());
        }
    }
    Ok(stopped)
}

impl Fleet {
    async fn delete_vm(&self, agent: &str, name: &str) -> Result<()> {
        let response = self
            .http
            .delete(format!("http://{agent}/vms/{name}"))
            .bearer_auth(&self.config.agent_token)
            .send()
            .await?;
        if response.status() != reqwest::StatusCode::NOT_FOUND {
            response.error_for_status()?;
        }
        Ok(())
    }
}

impl Fleet {
    /// Has `agent` take no more VMs and stop those still running after `deadline`.
    pub async fn drain(&self, agent: &str, deadline: Duration) -> Result<()> {
        let drain = Drain {
            deadline_seconds: Some(deadline.as_secs()),
        };
        let request = self.http.post(format!("http://{agent}/drain")).json(&drain);
        self.send(request).await
    }

    pub async fn undrain(&self, agent: &str) -> Result<()> {
        self.send(self.http.delete(format!("http://{agent}/drain")))
            .await
    }

    async fn send(&self, request: reqwest::RequestBuilder) -> Result<()> {
        request
            .bearer_auth(&self.config.agent_token)
            .send()
            .await?
            .error_for_status()?;
        Ok(())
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
