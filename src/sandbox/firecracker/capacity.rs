//! Sizes the group of Firecracker hosts to the VM memory in use: grows the group when it runs low,
//! and to shrink, drains the emptiest host and deletes it once its VMs are gone.

use std::{collections::HashMap, time::Duration};

use anyhow::Result;
use tokio_util::sync::CancellationToken;

use super::{FirecrackerConfig, Fleet, api::Inventory};

#[derive(Clone, Debug)]
pub(crate) struct CapacityConfig {
    /// VM memory each host offers, which the agents report too.
    pub node_memory_mib: u64,
    /// Free VM memory to keep across the fleet, so a burst doesn't wait for a node.
    pub headroom_mib: u64,
    pub min_nodes: u32,
    pub max_nodes: u32,
    pub interval: Duration,
}

/// Runs in the pool manager until `stop`.
pub(crate) async fn run(config: FirecrackerConfig, stop: CancellationToken) {
    let Some(capacity) = config.capacity.clone() else {
        return;
    };
    let fleet = match Fleet::new(config) {
        Ok(fleet) => fleet,
        Err(error) => return tracing::warn!(%error, "Firecracker capacity disabled"),
    };
    let mut interval = tokio::time::interval(capacity.interval);
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            _ = interval.tick() => {}
        }
        if let Err(error) = resize(&fleet, &capacity).await {
            tracing::warn!(error = %format!("{error:#}"), "Firecracker capacity not adjusted");
        }
    }
}

async fn resize(fleet: &Fleet, config: &CapacityConfig) -> Result<()> {
    let agents = fleet.survey().await?;
    let hosts = fleet.compute.target_size().await?;
    let wanted = wanted_nodes(&agents, config);
    tracing::info!(
        event = "firecracker_capacity",
        agents = agents.len(),
        hosts,
        wanted,
        used_mib = agents.values().map(|agent| agent.used_mib).sum::<u64>()
    );
    match Step::next(&agents, hosts, wanted) {
        Step::Grow => {
            for (agent, _) in agents.iter().filter(|(_, inventory)| inventory.draining) {
                fleet.drain(agent, false).await?;
            }
            fleet.compute.resize(wanted).await
        }
        Step::Drain(agent) => fleet.drain(&agent, true).await,
        Step::Remove(host) => fleet.compute.delete(&host).await,
        Step::Hold => Ok(()),
    }
}

/// Nodes for the VM memory in use plus the headroom.
pub(super) fn wanted_nodes(agents: &HashMap<String, Inventory>, config: &CapacityConfig) -> u32 {
    let used: u64 = agents.values().map(|agent| agent.used_mib).sum();
    let nodes = (used + config.headroom_mib).div_ceil(config.node_memory_mib.max(1));
    (nodes as u32).clamp(config.min_nodes, config.max_nodes)
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Step {
    Grow,
    /// Stop placing VMs on this agent so its node empties.
    Drain(String),
    /// This drained host is empty: delete it.
    Remove(String),
    Hold,
}

impl Step {
    pub fn next(agents: &HashMap<String, Inventory>, replicas: u32, wanted: u32) -> Self {
        if wanted > replicas {
            return Self::Grow;
        }
        if wanted == replicas {
            return Self::Hold;
        }
        let draining = agents.values().find(|agent| agent.draining);
        match draining {
            Some(agent) if agent.vms.is_empty() => Self::Remove(agent.node.clone()),
            Some(_) => Self::Hold,
            None => agents
                .iter()
                .min_by_key(|(agent, inventory)| (inventory.used_mib, (*agent).clone()))
                .map_or(Self::Hold, |(agent, _)| Self::Drain(agent.clone())),
        }
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/firecracker/capacity.rs"]
mod tests;
