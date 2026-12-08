//! What the control plane and a node's agent say to each other.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::{
    actor::ActorKey,
    sandbox::{ResourceLimits, secrets::CustomerSecrets},
};

/// Starts a VM for one actor: restored from the template of its size, with the actor's parked
/// database attached when this node holds one.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CreateVm {
    pub name: String,
    pub actor: ActorKey,
    pub resources: ResourceLimits,
    /// The actor's code bundle, encoded; VMs for it start from a snapshot that holds it loaded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// The secrets of the actor's project, which the snapshot's executor holds as it loads the
    /// code. The VM's host is assigned the same ones.
    #[serde(default, skip_serializing_if = "CustomerSecrets::is_empty")]
    pub secrets: CustomerSecrets,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Inventory {
    pub node: String,
    /// Memory the node gives VMs, and how much running VMs hold, at their full size. An agent
    /// that overcommits gives more than its pool.
    pub memory_mib: u64,
    pub used_mib: u64,
    /// The pages the agent has given the node's VMs, and each VM, which they keep until they
    /// stop: what they really hold of the pool.
    #[serde(default)]
    pub held_mib: u64,
    /// The node's pool of guest memory, and how much of it the agent keeps free: it takes no VM
    /// while less is. 0 from an agent that says neither.
    #[serde(default)]
    pub pool_mib: u64,
    #[serde(default)]
    pub reserve_mib: u64,
    #[serde(default)]
    pub vm_held_mib: HashMap<String, u64>,
    pub vms: Vec<String>,
    /// A draining agent starts no VMs, so its node can be removed once its VMs are gone.
    #[serde(default)]
    pub draining: bool,
    /// The node's disk has too little free for another VM's writes.
    #[serde(default)]
    pub disk_short: bool,
}

impl Inventory {
    pub fn free_mib(&self) -> u64 {
        match self.draining || self.short() || self.disk_short {
            true => 0,
            false => self.memory_mib.saturating_sub(self.used_mib),
        }
    }

    /// Whether the agent takes no VM because its VMs hold too much of the pool.
    pub fn short(&self) -> bool {
        short(self.pool_mib, self.reserve_mib, self.held_mib)
    }

    /// How full the node is, in the units of `memory_mib`: the larger of what its VMs hold at
    /// their full size and what they really hold of the pool the agent lets them fill.
    pub fn load_mib(&self) -> u64 {
        let held = match self.pool_mib.saturating_sub(self.reserve_mib) {
            0 => 0,
            usable => (self.held_mib * self.memory_mib / usable).min(self.memory_mib),
        };
        self.used_mib.max(held)
    }

    /// An agent whose pod is being deleted takes no new VMs, whatever it reports.
    pub fn leaving(mut self, leaving: bool) -> Self {
        self.draining |= leaving;
        self
    }
}

/// Whether VMs that hold `held_mib` leave less than the reserve free in the pool.
pub(crate) fn short(pool_mib: u64, reserve_mib: u64, held_mib: u64) -> bool {
    reserve_mib > 0 && held_mib + reserve_mib > pool_mib
}

/// Drains an agent: its VMs get `deadline_seconds` to go idle before their hosts are stopped.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Drain {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_seconds: Option<u64>,
}
