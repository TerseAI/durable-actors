//! Sizes the Firecracker node pool to the VM memory in use and the CPU VMs' requests reserve. At
//! three quarters of either it doubles the nodes; when one fewer would stay mostly empty of both
//! for a while, it drains the emptiest node and gives it up once its VMs are gone.

use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Result;
use async_trait::async_trait;
use tokio_util::sync::CancellationToken;

use super::{FirecrackerConfig, Fleet, api::Inventory, placeholders::Placeholders};
use crate::control_plane::ActorJwtIssuer;

/// The Deployment that holds one placeholder pod on each node, which the cluster autoscaler
/// follows, and the bounds on its replicas.
#[derive(Clone, Debug)]
pub(crate) struct CapacityConfig {
    pub namespace: String,
    pub deployment: String,
    pub limits: Limits,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    pub min_nodes: u32,
    pub max_nodes: u32,
}

const INTERVAL: Duration = Duration::from_secs(15);
const GROW_AT_PERCENT: u64 = 75;
const LOW_BELOW_PERCENT: u64 = 35;
const LOW_PERIOD: Duration = Duration::from_secs(15 * 60);
const DRAIN_DEADLINE: Duration = Duration::from_secs(15 * 60);

#[async_trait]
pub(crate) trait Nodes: Send + Sync {
    /// The nodes asked for, those still booting included.
    async fn target(&self) -> Result<u32>;
    async fn resize(&self, nodes: u32) -> Result<()>;
    /// Makes `node` the one the next smaller resize gives up.
    async fn release(&self, node: &str) -> Result<()>;
}

#[async_trait]
pub(crate) trait Drains: Send + Sync {
    /// Stops placing VMs on the agent, or places them again.
    async fn drain(&self, agent: &str, draining: bool) -> Result<()>;
}

#[async_trait]
impl Drains for Arc<Fleet> {
    async fn drain(&self, agent: &str, draining: bool) -> Result<()> {
        match draining {
            true => Fleet::drain(self, agent, DRAIN_DEADLINE).await,
            false => self.undrain(agent).await,
        }
    }
}

/// Runs in the pool manager until `stop`.
pub(crate) async fn run(
    config: FirecrackerConfig,
    issuer: ActorJwtIssuer,
    stop: CancellationToken,
) {
    let Some(capacity) = config.capacity.clone() else {
        return;
    };
    let mut capacity = match Capacity::connect(config, issuer, capacity).await {
        Ok(capacity) => capacity,
        Err(error) => {
            return tracing::warn!(error = %format!("{error:#}"), "Firecracker capacity disabled");
        }
    };
    let mut interval = tokio::time::interval(INTERVAL);
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            _ = interval.tick() => {}
        }
        if let Err(error) = capacity.pass().await {
            tracing::warn!(error = %format!("{error:#}"), "Firecracker capacity not adjusted");
        }
    }
}

struct Capacity {
    fleet: Arc<Fleet>,
    nodes: Box<dyn Nodes>,
    drains: Option<Box<dyn Drains>>,
    limits: Limits,
    low_since: Option<Instant>,
    draining: Option<String>,
}

impl Capacity {
    async fn connect(
        config: FirecrackerConfig,
        issuer: ActorJwtIssuer,
        capacity: CapacityConfig,
    ) -> Result<Self> {
        let fleet = Arc::new(Fleet::new(config, issuer).await?);
        Ok(Self {
            nodes: Box::new(Placeholders::connect(&capacity.namespace, capacity.deployment).await?),
            drains: Some(Box::new(fleet.clone())),
            fleet,
            limits: capacity.limits,
            low_since: None,
            draining: None,
        })
    }

    async fn pass(&mut self) -> Result<()> {
        let agents = self.fleet.survey().await?;
        self.draining.take_if(|agent| !agents.contains_key(agent));
        let observed = Observed {
            agents,
            replicas: self.nodes.target().await?,
            draining: self.draining.clone(),
        };
        let step = observed.step(self.limits, self.low_for(observed.low(self.limits)));
        report(&observed, &step);
        self.apply(step).await
    }

    fn low_for(&mut self, low: bool) -> Duration {
        if !low || self.drains.is_none() {
            self.low_since = None;
            return Duration::ZERO;
        }
        self.low_since.get_or_insert_with(Instant::now).elapsed()
    }

    async fn apply(&mut self, step: Step) -> Result<()> {
        match step {
            Step::Hold => Ok(()),
            Step::Grow(nodes) => {
                self.resume().await?;
                self.nodes.resize(nodes).await
            }
            Step::Drain(agent) => {
                self.drain(&agent, true).await?;
                self.draining = Some(agent);
                Ok(())
            }
            Step::Remove { node, nodes } => {
                self.nodes.release(&node).await?;
                self.nodes.resize(nodes).await
            }
        }
    }

    async fn resume(&mut self) -> Result<()> {
        if let Some(agent) = &self.draining {
            self.drain(agent, false).await?;
            self.draining = None;
        }
        Ok(())
    }

    async fn drain(&self, agent: &str, draining: bool) -> Result<()> {
        match &self.drains {
            Some(drains) => drains.drain(agent, draining).await,
            None => Ok(()),
        }
    }
}

fn report(observed: &Observed, step: &Step) {
    let share = |given: u64, taken: u64| taken as f64 / given.max(1) as f64;
    let (memory_mib, used_mib) = observed.total(Measure::Memory);
    let (cpu_millis, reserved_cpu_millis) = observed.total(Measure::Cpu);
    tracing::info!(
        event = "firecracker_capacity",
        ready_nodes = observed.agents.len(),
        wanted_nodes = step.nodes().unwrap_or(observed.replicas),
        memory_mib,
        used_mib,
        held_mib = observed.held_mib(),
        utilization = share(memory_mib, used_mib),
        cpu_millis,
        reserved_cpu_millis,
        cpu_utilization = share(cpu_millis, reserved_cpu_millis),
        action = step.action(),
    );
}

/// What the pool is sized by: the memory each node gives VMs at their full size, and the CPU it
/// gives their requests.
#[derive(Clone, Copy)]
enum Measure {
    Memory,
    Cpu,
}

const MEASURES: [Measure; 2] = [Measure::Memory, Measure::Cpu];

impl Measure {
    fn given(self, agent: &Inventory) -> u64 {
        match self {
            Self::Memory => agent.memory_mib,
            Self::Cpu => agent.cpu_millis,
        }
    }

    fn taken(self, agent: &Inventory) -> u64 {
        match self {
            Self::Memory => agent.used_mib,
            Self::Cpu => agent.reserved_cpu_millis,
        }
    }
}

/// What one pass sees: every answering agent by address, the nodes asked for, and the agent being
/// drained.
pub(super) struct Observed {
    pub agents: HashMap<String, Inventory>,
    pub replicas: u32,
    pub draining: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Step {
    Hold,
    /// Ask for this many nodes.
    Grow(u32),
    /// Stop placing VMs on this agent so its node empties.
    Drain(String),
    /// The drained node is empty: give it up, leaving `nodes`.
    Remove {
        node: String,
        nodes: u32,
    },
}

impl Observed {
    /// `low_for` is how long [`Self::low`] has held.
    pub fn step(&self, limits: Limits, low_for: Duration) -> Step {
        if let Some(nodes) = self.grown(limits) {
            return Step::Grow(nodes);
        }
        match &self.draining {
            Some(agent) => self.removal(agent),
            None if low_for >= LOW_PERIOD => self.emptiest().map_or(Step::Hold, Step::Drain),
            None => Step::Hold,
        }
    }

    /// One fewer node would still be mostly empty, and none is booting or draining.
    pub fn low(&self, limits: Limits) -> bool {
        self.draining.is_none()
            && self.booting() == 0
            && self.replicas > limits.min_nodes
            && self.serving().count() > 1
            && MEASURES.into_iter().all(|measure| self.low_in(measure))
    }

    fn low_in(&self, measure: Measure) -> bool {
        let one_fewer = self.serving_given(measure) - self.node_given(measure);
        let taken = self.total(measure).1;
        taken == 0 || taken * 100 < one_fewer * LOW_BELOW_PERCENT
    }

    /// Counts booting nodes as capacity, so one burst doubles the nodes once.
    fn grown(&self, limits: Limits) -> Option<u32> {
        let full = MEASURES.into_iter().any(|measure| self.full_in(measure));
        let wanted = match full {
            true => self.replicas + self.serving().count() as u32,
            false => self.replicas,
        }
        .clamp(limits.min_nodes, limits.max_nodes);
        (wanted > self.replicas).then_some(wanted)
    }

    fn full_in(&self, measure: Measure) -> bool {
        let booting = self.node_given(measure) * u64::from(self.booting());
        let expected = self.serving_given(measure) + booting;
        expected > 0 && self.total(measure).1 * 100 >= expected * GROW_AT_PERCENT
    }

    /// A node already given up stays listed until the cluster removes it, and isn't given up twice.
    fn removal(&self, agent: &str) -> Step {
        let given_up = (self.replicas as usize) < self.agents.len();
        match self.agents.get(agent) {
            Some(inventory) if inventory.vms.is_empty() && !given_up => Step::Remove {
                node: inventory.node.clone(),
                nodes: self.replicas.saturating_sub(1),
            },
            _ => Step::Hold,
        }
    }

    fn emptiest(&self) -> Option<String> {
        self.serving()
            .min_by_key(|(agent, inventory)| (inventory.used_mib, (*agent).clone()))
            .map(|(agent, _)| agent.clone())
    }

    fn serving(&self) -> impl Iterator<Item = (&String, &Inventory)> {
        self.agents
            .iter()
            .filter(|(agent, _)| self.draining.as_ref() != Some(*agent))
    }

    fn serving_given(&self, measure: Measure) -> u64 {
        self.serving().map(|(_, agent)| measure.given(agent)).sum()
    }

    fn node_given(&self, measure: Measure) -> u64 {
        self.serving_given(measure) / (self.serving().count() as u64).max(1)
    }

    fn booting(&self) -> u32 {
        self.replicas.saturating_sub(self.agents.len() as u32)
    }

    /// What every node gives and what VMs take of it, draining nodes included.
    fn total(&self, measure: Measure) -> (u64, u64) {
        let sum = |of: fn(Measure, &Inventory) -> u64| {
            self.agents.values().map(|agent| of(measure, agent)).sum()
        };
        (sum(Measure::given), sum(Measure::taken))
    }

    fn held_mib(&self) -> u64 {
        self.agents.values().map(|agent| agent.held_mib).sum()
    }
}

impl Step {
    fn nodes(&self) -> Option<u32> {
        match self {
            Self::Grow(nodes) | Self::Remove { nodes, .. } => Some(*nodes),
            Self::Hold | Self::Drain(_) => None,
        }
    }

    fn action(&self) -> &'static str {
        match self {
            Self::Hold => "none",
            Self::Grow(_) => "grow",
            Self::Drain(_) | Self::Remove { .. } => "shrink",
        }
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/firecracker/capacity.rs"]
mod tests;
