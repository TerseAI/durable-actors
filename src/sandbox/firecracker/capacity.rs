use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Result;
use tokio_util::sync::CancellationToken;

use super::{
    FirecrackerConfig, Fleet, api::Inventory, caller_identity::Credentials,
    placeholders::Placeholders,
};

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

pub(crate) async fn run(
    config: FirecrackerConfig,
    credentials: Arc<dyn Credentials>,
    stop: CancellationToken,
) {
    let Some(capacity) = config.capacity.clone() else {
        return;
    };
    let mut capacity = match Capacity::connect(config, credentials, capacity).await {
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
    fleet: Fleet,
    nodes: Placeholders,
    limits: Limits,
    low_since: Option<Instant>,
}

impl Capacity {
    async fn connect(
        config: FirecrackerConfig,
        credentials: Arc<dyn Credentials>,
        capacity: CapacityConfig,
    ) -> Result<Self> {
        Ok(Self {
            nodes: Placeholders::connect(&capacity.namespace, capacity.deployment).await?,
            fleet: Fleet::new(config, credentials).await?,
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
        self.apply(step).await
    }

    fn low_for(&mut self, low: bool) -> Duration {
        if !low {
            self.low_since = None;
            return Duration::ZERO;
        }
        self.low_since.get_or_insert_with(Instant::now).elapsed()
    }

    async fn apply(&self, step: Step) -> Result<()> {
        match step {
            Step::Hold => Ok(()),
            Step::Grow(nodes) => self.nodes.resize(nodes).await,
            Step::Drain(sandboxd) => self.fleet.drain(&sandboxd).await,
            Step::Remove { node, nodes } => {
                self.nodes.release(&node).await?;
                self.nodes.resize(nodes).await
            }
        }
    }
}

fn drained(daemons: &HashMap<String, Inventory>) -> Option<String> {
    daemons
        .iter()
        .filter(|(_, inventory)| inventory.draining && !inventory.stopping)
        .map(|(sandboxd, _)| sandboxd)
        .min()
        .cloned()
}

fn report(observed: &Observed, step: &Step) {
    let (memory_mib, used_mib) = observed.total(Measure::Memory);
    let (cpu_millis, reserved_cpu_millis) = observed.total(Measure::Cpu);
    tracing::info!(
        event = "firecracker_capacity",
        ready_nodes = observed.daemons.len(),
        wanted_nodes = step.nodes().unwrap_or(observed.replicas),
        memory_mib,
        used_mib,
        utilization = used_mib as f64 / memory_mib.max(1) as f64,
        cpu_millis,
        reserved_cpu_millis,
        cpu_utilization = reserved_cpu_millis as f64 / cpu_millis.max(1) as f64,
        action = step.action(),
    );
}

#[derive(Clone, Copy)]
enum Measure {
    Memory,
    Cpu,
}

impl Measure {
    const ALL: [Self; 2] = [Self::Memory, Self::Cpu];

    fn given(self, sandboxd: &Inventory) -> u64 {
        match self {
            Self::Memory => sandboxd.memory_mib,
            Self::Cpu => sandboxd.cpu_millis,
        }
    }

    /// A node short of disk takes no VMs, so all its memory counts as taken.
    fn taken(self, sandboxd: &Inventory) -> u64 {
        match self {
            Self::Memory if sandboxd.disk_short => sandboxd.memory_mib,
            Self::Memory => sandboxd.used_mib,
            Self::Cpu => sandboxd.reserved_cpu_millis,
        }
    }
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
        self.draining.is_none()
            && self.booting() == 0
            && self.replicas > limits.min_nodes
            && self.serving().count() > 1
            && Measure::ALL.into_iter().all(|measure| self.low_in(measure))
    }

    fn low_in(&self, measure: Measure) -> bool {
        let one_fewer = self.serving_given(measure) - self.node_given(measure);
        self.total(measure).1 * 100 < one_fewer * LOW_BELOW_PERCENT
    }

    /// Booting nodes count as capacity, so one burst doubles the nodes once.
    fn grown(&self, limits: Limits) -> Option<u32> {
        let full = Measure::ALL
            .into_iter()
            .any(|measure| self.full_in(measure));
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
            .min_by_key(|(sandboxd, inventory)| {
                (Measure::Memory.taken(inventory), (*sandboxd).clone())
            })
            .map(|(sandboxd, _)| sandboxd.clone())
    }

    fn serving(&self) -> impl Iterator<Item = (&String, &Inventory)> {
        self.daemons
            .iter()
            .filter(|(sandboxd, _)| self.draining.as_ref() != Some(*sandboxd))
    }

    fn serving_given(&self, measure: Measure) -> u64 {
        self.serving()
            .map(|(_, sandboxd)| measure.given(sandboxd))
            .sum()
    }

    fn node_given(&self, measure: Measure) -> u64 {
        self.serving_given(measure) / (self.serving().count() as u64).max(1)
    }

    fn booting(&self) -> u32 {
        self.replicas.saturating_sub(self.daemons.len() as u32)
    }

    fn total(&self, measure: Measure) -> (u64, u64) {
        let given = self
            .daemons
            .values()
            .map(|sandboxd| measure.given(sandboxd));
        let taken = self
            .daemons
            .values()
            .map(|sandboxd| measure.taken(sandboxd));
        (given.sum(), taken.sum())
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
