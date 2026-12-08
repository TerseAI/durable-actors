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
use crate::control_plane::ActorJwtIssuer;

pub mod agent;
mod agents;
mod api;
pub(crate) mod capacity;
#[cfg(target_os = "linux")]
pub mod guest;
mod identity;
mod placeholders;
mod shape;
pub(crate) mod sizes;

use agents::{Agent, AgentListing};
use api::{CreateVm, Drain, Inventory};
use identity::{AgentIdentities, ClusterTokens, TlsIntroductions};
use shape::VmShape;

/// Where the control plane finds the agents: the pods `agent_selector` matches in `namespace`,
/// on `agent_port`.
#[derive(Clone)]
pub(crate) struct FirecrackerConfig {
    pub namespace: String,
    pub agent_selector: String,
    pub agent_port: u16,
    /// Set where the pool manager sizes the node pool.
    pub capacity: Option<capacity::CapacityConfig>,
}

pub(crate) async fn provider(
    config: FirecrackerConfig,
    issuer: ActorJwtIssuer,
    secrets: Arc<dyn SecretResolver>,
    connections: super::connections::HostConnections,
) -> Result<RemoteSandboxProvider> {
    let fleet = Arc::new(Fleet::new(config, issuer).await?);
    RemoteSandboxProvider::new("firecracker", Arc::new(fleet), secrets, connections)
}

pub(crate) struct Fleet {
    pods: Arc<dyn AgentListing>,
    config: FirecrackerConfig,
    /// Signs the ticket each request to an agent carries.
    issuer: ActorJwtIssuer,
    /// The certificate each agent proved its own, which its connection alone accepts.
    identities: AgentIdentities,
    view: Mutex<FleetView>,
    /// Held by the one survey running, which a burst's other placements wait for.
    surveying: tokio::sync::Mutex<()>,
    /// The agents found by the last listing, by address; it changes only as nodes come and go.
    hosts: Mutex<Option<(Instant, Agents)>>,
    /// Held by the one listing running.
    listing: tokio::sync::Mutex<()>,
}

type Agents = Arc<HashMap<String, Agent>>;

/// Each agent's free memory and CPU from the last survey, less the VMs placed since, so a burst costs one
/// survey of the fleet rather than one per VM.
#[derive(Default)]
struct FleetView {
    surveyed: Option<Instant>,
    agents: HashMap<String, Inventory>,
}

const SURVEY_INTERVAL: Duration = Duration::from_secs(1);
/// A wake's path doesn't wait for the Kubernetes API each time.
const HOST_LISTING_INTERVAL: Duration = Duration::from_secs(30);
const INVENTORY_TIMEOUT: Duration = Duration::from_secs(5);

impl Fleet {
    pub async fn new(config: FirecrackerConfig, issuer: ActorJwtIssuer) -> Result<Self> {
        let pods =
            agents::AgentPods::connect(&config.namespace, config.agent_selector.clone()).await?;
        let identities = AgentIdentities::new(
            Arc::new(TlsIntroductions::new(config.agent_port, issuer.clone())),
            ClusterTokens::load(Arc::new(pods.token_keys())),
            config.namespace.clone(),
        );
        Ok(Self::of(Arc::new(pods), identities, config, issuer))
    }

    fn of(
        pods: Arc<dyn AgentListing>,
        identities: AgentIdentities,
        config: FirecrackerConfig,
        issuer: ActorJwtIssuer,
    ) -> Self {
        Self {
            pods,
            config,
            issuer,
            identities,
            view: Mutex::default(),
            surveying: tokio::sync::Mutex::new(()),
            hosts: Mutex::default(),
            listing: tokio::sync::Mutex::new(()),
        }
    }

    /// Agents that can fit `size`: the one on `node` first, then the emptiest. A stale view is
    /// used while it is surveyed again in the background; a placement waits for the survey only
    /// when there is no view yet or the stale one has no room.
    async fn candidates(self: &Arc<Self>, node: Option<&str>, size: Size) -> Result<Vec<String>> {
        let surveyed = self.view.lock().unwrap().surveyed;
        let stale = surveyed.is_none_or(|surveyed| surveyed.elapsed() > SURVEY_INTERVAL);
        let fits = self.fits(node, size);
        if !stale {
            return Ok(fits);
        }
        if fits.is_empty() {
            self.refresh(surveyed).await?;
            return Ok(self.fits(node, size));
        }
        let fleet = self.clone();
        tokio::spawn(async move {
            if let Err(error) = fleet.refresh(surveyed).await {
                tracing::warn!(error = %format!("{error:#}"), "Firecracker fleet not surveyed");
            }
        });
        Ok(fits)
    }

    fn fits(&self, node: Option<&str>, size: Size) -> Vec<String> {
        order(&self.view.lock().unwrap().agents, node, size)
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

    /// Every agent's inventory; one that doesn't answer, or has not proven its certificate, is
    /// left out.
    async fn survey(&self) -> Result<HashMap<String, Inventory>> {
        let agents = self.agents().await?;
        let surveyed = futures_util::future::join_all(agents.iter().map(|(address, agent)| {
            let inventory = self.inventory(address);
            async move {
                let inventory = inventory.await;
                (
                    address.clone(),
                    inventory.map(|inventory| inventory.leaving(agent.leaving)),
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

    fn placed(&self, agent: &str, size: Size, full: bool) {
        if let Some(inventory) = self.view.lock().unwrap().agents.get_mut(agent) {
            inventory.used_mib = match full {
                true => inventory.memory_mib,
                false => inventory.used_mib + size.memory_mib,
            };
            inventory.reserved_cpu_millis += size.cpu_millis;
        }
    }

    async fn agents(&self) -> Result<Agents> {
        self.listed_within(HOST_LISTING_INTERVAL).await
    }

    async fn listed_within(&self, age: Duration) -> Result<Agents> {
        let _listing = self.listing.lock().await;
        if let Some((listed, agents)) = self.hosts.lock().unwrap().as_ref()
            && listed.elapsed() < age
        {
            return Ok(agents.clone());
        }
        let agents: Agents = Arc::new(
            self.pods
                .running()
                .await?
                .into_iter()
                .map(|agent| {
                    let address = format!("{}:{}", agent.address, self.config.agent_port);
                    (address, agent)
                })
                .collect(),
        );
        self.identities.keep(agents.values());
        *self.hosts.lock().unwrap() = Some((Instant::now(), agents.clone()));
        Ok(agents)
    }

    async fn inventory(&self, agent: &str) -> Result<Inventory> {
        let inventory = async {
            let response = self
                .call(agent, reqwest::Method::GET, "/inventory", Vec::new())
                .await?;
            anyhow::Ok(response.error_for_status()?.json().await?)
        };
        tokio::time::timeout(INVENTORY_TIMEOUT, inventory)
            .await
            .with_context(|| format!("Firecracker agent {agent} did not answer in time"))?
    }

    async fn create_on(&self, agent: &str, vm: &CreateVm) -> Result<SpareHandle, Placement> {
        let body = serde_json::to_vec(vm).map_err(|error| Placement::Failed(error.into()))?;
        let response = self
            .call(agent, reqwest::Method::POST, "/vms", body)
            .await
            .map_err(Placement::Unavailable)?;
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

    /// Sends `agent` a request with the ticket it takes for exactly this method, path and body,
    /// over the connection that accepts only the certificate the agent proved its own. An agent
    /// the control plane has not met proves it first. That is in a survey, which meets every
    /// listed agent before any is given a VM. An agent that is not the one last listed at its
    /// address is listed and met again, and the request sent once more.
    async fn call(
        &self,
        agent: &str,
        method: reqwest::Method,
        path: &str,
        body: Vec<u8>,
    ) -> Result<reqwest::Response> {
        let body = bytes::Bytes::from(body);
        let listed = self.listed(agent).await?;
        let unmet = match self
            .send_to(&listed, method.clone(), path, body.clone())
            .await
        {
            Err(Unsent::Unmet(unmet)) => unmet,
            sent => return Ok(sent?),
        };
        let Some(present) = self.present(agent, &listed, &unmet).await else {
            return Err(unmet.error);
        };
        Ok(self.send_to(&present, method, path, body).await?)
    }

    async fn send_to(
        &self,
        listed: &Agent,
        method: reqwest::Method,
        path: &str,
        body: bytes::Bytes,
    ) -> Result<reqwest::Response, Unsent> {
        let pinned = match self.identities.pinned(listed).await {
            Ok(pinned) => pinned,
            Err(error) => return Err(Unmet::unproven(error)),
        };
        let request = pinned
            .request(&self.issuer, method, path, body)
            .map_err(Unsent::Failed)?;
        match request.send().await {
            Err(error) if error.is_connect() => {
                self.identities.forget(listed);
                Err(Unmet::refused(error))
            }
            sent => sent.map_err(|error| Unsent::Failed(error.into())),
        }
    }

    /// The agent to meet after `listed` was not: the pod a fresh listing has at the address. A
    /// pod that did not prove its certificate is not met twice.
    async fn present(&self, agent: &str, listed: &Agent, unmet: &Unmet) -> Option<Agent> {
        let present = match self.relisted(agent).await {
            Ok(present) => present,
            Err(error) => {
                tracing::warn!(error = %format!("{error:#}"), agent, "Firecracker agent not listed again");
                return None;
            }
        };
        let replaced = present.uid != listed.uid;
        tracing::info!(event = "firecracker_agent_met_again", agent, pod = %present.name,
            was = %listed.name, replaced, error = %format!("{:#}", unmet.error),
            "Firecracker agent is not the one last met");
        (replaced || unmet.forgotten).then_some(present)
    }

    /// The agent at this address, as Kubernetes lists it. The last listing answers, however old,
    /// so a wake doesn't wait for one; an agent it lacks may have started since, so the listing is
    /// taken again unless it is as fresh as a survey.
    async fn listed(&self, agent: &str) -> Result<Agent> {
        match self.last_listed(agent) {
            Some(listed) => Ok(listed),
            None => self.relisted(agent).await,
        }
    }

    /// A burst that finds an agent replaced lists the agents once.
    async fn relisted(&self, agent: &str) -> Result<Agent> {
        let agents = self.listed_within(SURVEY_INTERVAL).await?;
        let listed = agents
            .get(agent)
            .with_context(|| format!("Firecracker agent {agent} is not running"))?;
        Ok(listed.clone())
    }

    fn last_listed(&self, agent: &str) -> Option<Agent> {
        let hosts = self.hosts.lock().unwrap();
        hosts.as_ref()?.1.get(agent).cloned()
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

/// Why an agent got no answer to a request.
enum Unsent {
    Unmet(Unmet),
    Failed(anyhow::Error),
}

/// No connection to the agent was made, so nothing was sent and the request can go again.
struct Unmet {
    error: anyhow::Error,
    /// The certificate it proved before was forgotten: the agent serves another, as one that
    /// restarted does, or refused the connection.
    forgotten: bool,
}

impl Unmet {
    fn unproven(error: anyhow::Error) -> Unsent {
        Unsent::Unmet(Self {
            error,
            forgotten: false,
        })
    }

    /// An agent that does not answer in time is not met again: its node is likely gone.
    fn refused(error: reqwest::Error) -> Unsent {
        match error.is_timeout() {
            true => Unsent::Failed(error.into()),
            false => Unsent::Unmet(Self {
                error: error.into(),
                forgotten: true,
            }),
        }
    }
}

impl From<Unsent> for anyhow::Error {
    fn from(unsent: Unsent) -> Self {
        match unsent {
            Unsent::Unmet(unmet) => unmet.error,
            Unsent::Failed(error) => error,
        }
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
        let size = Size::of(&request.resources);
        let vm = CreateVm {
            name: request.name.clone(),
            actor: placement.actor.clone(),
            resources: request.resources.clone(),
            code: placement.code.clone(),
            secrets: placement.secrets.clone(),
        };
        let mut last = anyhow::Error::new(super::NoCapacity)
            .context("no Firecracker agent has room for the VM");
        for agent in self.candidates(placement.node.as_deref(), size).await? {
            self.placed(&agent, size, false);
            match self.create_on(&agent, &vm).await {
                Ok(spare) => {
                    return Ok(SpareHandle {
                        canonical_region: request.canonical_region.clone(),
                        ..spare
                    });
                }
                Err(Placement::Unavailable(error)) => {
                    tracing::warn!(error = %format!("{error:#}"), agent, "Firecracker agent did not start the VM");
                    self.placed(&agent, Size::default(), true);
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

    fn prepare_sizes(&self, sizes: Vec<super::ResourceLimits>) {
        self.prepare_templates(sizes);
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
            .call(
                agent,
                reqwest::Method::DELETE,
                &format!("/vms/{name}"),
                Vec::new(),
            )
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
        self.send(agent, reqwest::Method::POST, serde_json::to_vec(&drain)?)
            .await
    }

    pub async fn undrain(&self, agent: &str) -> Result<()> {
        self.send(agent, reqwest::Method::DELETE, Vec::new()).await
    }

    async fn send(&self, agent: &str, method: reqwest::Method, body: Vec<u8>) -> Result<()> {
        self.call(agent, method, "/drain", body)
            .await?
            .error_for_status()?;
        Ok(())
    }
}

/// What a VM takes of its node: its full memory and its CPU request.
#[derive(Clone, Copy, Debug, Default)]
struct Size {
    memory_mib: u64,
    cpu_millis: u64,
}

impl Size {
    fn of(resources: &super::ResourceLimits) -> Self {
        Self {
            memory_mib: u64::from(VmShape::of(resources).memory_mib),
            cpu_millis: u64::from(resources.cpu_millis),
        }
    }
}

/// Agents with room for `size`, the one on `node` first, then by most free memory.
fn order(agents: &HashMap<String, Inventory>, node: Option<&str>, size: Size) -> Vec<String> {
    let mut fits: Vec<(&String, &Inventory)> = agents
        .iter()
        .filter(|(_, inventory)| inventory.fits(size.memory_mib, size.cpu_millis))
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
