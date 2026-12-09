use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Result;
use async_trait::async_trait;
use tokio_util::sync::CancellationToken;

use super::{FirecrackerConfig, Fleet, api::Inventory, placeholders::Placeholders};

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
    async fn target(&self) -> Result<u32>;
    async fn resize(&self, nodes: u32) -> Result<()>;
    async fn release(&self, node: &str) -> Result<()>;
    async fn holds(&self, node: &str) -> Result<bool>;
}

#[async_trait]
pub(crate) trait Drains: Send + Sync {
    async fn drain(&self, sandboxd: &str, draining: bool) -> Result<()>;
}

#[async_trait]
impl Drains for Arc<Fleet> {
    async fn drain(&self, sandboxd: &str, draining: bool) -> Result<()> {
        match draining {
            true => Fleet::drain(self, sandboxd, DRAIN_DEADLINE).await,
            false => self.undrain(sandboxd).await,
        }
    }
}

pub(crate) async fn run(config: FirecrackerConfig, stop: CancellationToken) {
    let Some(capacity) = config.capacity.clone() else {
        return;
    };
    let mut capacity = match Capacity::connect(config, capacity).await {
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
}

impl Capacity {
    async fn connect(config: FirecrackerConfig, capacity: CapacityConfig) -> Result<Self> {
        let fleet = Arc::new(Fleet::new(config).await?);
        Ok(Self {
            nodes: Box::new(Placeholders::connect(&capacity.namespace, capacity.deployment).await?),
            drains: Some(Box::new(fleet.clone())),
            fleet,
            limits: capacity.limits,
            low_since: None,
        })
    }

    async fn pass(&mut self) -> Result<()> {
        let daemons = self.fleet.survey().await?;
        let draining = drained(&daemons);
        let given_up = match draining.as_ref().and_then(|sandboxd| daemons.get(sandboxd)) {
            Some(inventory) if inventory.vms.is_empty() => {
                !self.nodes.holds(&inventory.node).await?
            }
            _ => false,
        };
        let observed = Observed {
            daemons,
            replicas: self.nodes.target().await?,
            draining,
            given_up,
        };
        let step = observed.step(self.limits, self.low_for(observed.low(self.limits)));
        report(&observed, &step);
        let undrain = observed.draining.filter(|_| !observed.given_up);
        self.apply(step, undrain).await
    }

    fn low_for(&mut self, low: bool) -> Duration {
        if !low || self.drains.is_none() {
            self.low_since = None;
            return Duration::ZERO;
        }
        self.low_since.get_or_insert_with(Instant::now).elapsed()
    }

    async fn apply(&self, step: Step, undrain: Option<String>) -> Result<()> {
        match step {
            Step::Hold => Ok(()),
            Step::Grow(nodes) => {
                if let Some(sandboxd) = undrain {
                    self.drain(&sandboxd, false).await?;
                }
                self.nodes.resize(nodes).await
            }
            Step::Drain(sandboxd) => self.drain(&sandboxd, true).await,
            Step::Remove { node, nodes } => {
                self.nodes.release(&node).await?;
                self.nodes.resize(nodes).await
            }
        }
    }

    async fn drain(&self, sandboxd: &str, draining: bool) -> Result<()> {
        match &self.drains {
            Some(drains) => drains.drain(sandboxd, draining).await,
            None => Ok(()),
        }
    }
}

fn drained(daemons: &HashMap<String, Inventory>) -> Option<String> {
    daemons
        .iter()
        .filter(|(_, inventory)| inventory.draining && !inventory.leaving)
        .map(|(sandboxd, _)| sandboxd)
        .min()
        .cloned()
}

fn report(observed: &Observed, step: &Step) {
    let (memory_mib, used_mib) = (observed.memory_mib(), observed.used_mib());
    tracing::info!(
        event = "firecracker_capacity",
        ready_nodes = observed.daemons.len(),
        wanted_nodes = step.nodes().unwrap_or(observed.replicas),
        memory_mib,
        used_mib,
        utilization = used_mib as f64 / memory_mib.max(1) as f64,
        action = step.action(),
    );
}

pub(super) struct Observed {
    pub daemons: HashMap<String, Inventory>,
    pub replicas: u32,
    pub draining: Option<String>,
    pub given_up: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Step {
    Hold,
    Grow(u32),
    Drain(String),
    Remove { node: String, nodes: u32 },
}

impl Observed {
    pub fn step(&self, limits: Limits, low_for: Duration) -> Step {
        if let Some(nodes) = self.grown(limits) {
            return Step::Grow(nodes);
        }
        match &self.draining {
            Some(sandboxd) => self.removal(sandboxd, limits),
            None if low_for >= LOW_PERIOD => self.emptiest().map_or(Step::Hold, Step::Drain),
            None => Step::Hold,
        }
    }

    pub fn low(&self, limits: Limits) -> bool {
        let one_fewer_mib = self.serving_mib().saturating_sub(self.node_mib());
        self.draining.is_none()
            && self.booting() == 0
            && self.replicas > limits.min_nodes
            && self.serving().count() > 1
            && self.used_mib() * 100 < one_fewer_mib * LOW_BELOW_PERCENT
    }

    /// Booting nodes count as capacity, so one burst doubles the nodes once.
    fn grown(&self, limits: Limits) -> Option<u32> {
        let expected_mib = self.serving_mib() + self.node_mib() * u64::from(self.booting());
        let full = expected_mib > 0 && self.used_mib() * 100 >= expected_mib * GROW_AT_PERCENT;
        let wanted = match full {
            true => self.replicas + self.serving().count() as u32,
            false => self.replicas,
        }
        .clamp(limits.min_nodes, limits.max_nodes);
        (wanted > self.replicas).then_some(wanted)
    }

    fn removal(&self, sandboxd: &str, limits: Limits) -> Step {
        let removable = !self.given_up && self.replicas > limits.min_nodes;
        match self.daemons.get(sandboxd) {
            Some(inventory) if inventory.vms.is_empty() && removable => Step::Remove {
                node: inventory.node.clone(),
                nodes: self.replicas - 1,
            },
            _ => Step::Hold,
        }
    }

    fn emptiest(&self) -> Option<String> {
        self.serving()
            .min_by_key(|(sandboxd, inventory)| (inventory.used_mib, (*sandboxd).clone()))
            .map(|(sandboxd, _)| sandboxd.clone())
    }

    fn serving(&self) -> impl Iterator<Item = (&String, &Inventory)> {
        self.daemons
            .iter()
            .filter(|(sandboxd, _)| self.draining.as_ref() != Some(*sandboxd))
    }

    fn serving_mib(&self) -> u64 {
        self.serving()
            .map(|(_, sandboxd)| sandboxd.memory_mib)
            .sum()
    }

    fn node_mib(&self) -> u64 {
        self.serving_mib() / (self.serving().count() as u64).max(1)
    }

    fn booting(&self) -> u32 {
        self.replicas.saturating_sub(self.daemons.len() as u32)
    }

    fn memory_mib(&self) -> u64 {
        self.daemons
            .values()
            .map(|sandboxd| sandboxd.memory_mib)
            .sum()
    }

    fn used_mib(&self) -> u64 {
        self.daemons
            .values()
            .map(|sandboxd| sandboxd.used_mib)
            .sum()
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
