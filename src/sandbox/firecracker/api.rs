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
    /// Memory the node gives VMs, and how much running VMs hold, at their full size.
    pub memory_mib: u64,
    pub used_mib: u64,
    /// The pages the agent has given the node's VMs, and each VM, which they keep until they
    /// stop: what they really hold of `used_mib`. Reported, not placed by.
    #[serde(default)]
    pub held_mib: u64,
    #[serde(default)]
    pub vm_held_mib: HashMap<String, u64>,
    /// CPU the node gives VMs' requests, and how much of it running VMs request. 0 from an agent
    /// that does not say, which is placed by memory alone.
    #[serde(default)]
    pub cpu_millis: u64,
    #[serde(default)]
    pub reserved_cpu_millis: u64,
    pub vms: Vec<String>,
    /// A draining agent starts no VMs, so its node can be removed once its VMs are gone.
    #[serde(default)]
    pub draining: bool,
    /// The node's disk has too little free for another VM's writes.
    #[serde(default)]
    pub disk_short: bool,
}

impl Inventory {
    /// Whether the node takes a VM of `memory_mib` that requests `cpu_millis`.
    pub fn fits(&self, memory_mib: u64, cpu_millis: u64) -> bool {
        self.free_mib() >= memory_mib && self.free_cpu_millis() >= cpu_millis
    }

    pub fn free_mib(&self) -> u64 {
        match self.draining || self.disk_short {
            true => 0,
            false => self.memory_mib.saturating_sub(self.used_mib),
        }
    }

    pub fn free_cpu_millis(&self) -> u64 {
        match self.cpu_millis {
            0 => u64::MAX,
            cpu_millis => cpu_millis.saturating_sub(self.reserved_cpu_millis),
        }
    }

    /// An agent whose pod is being deleted takes no new VMs, whatever it reports.
    pub fn leaving(mut self, leaving: bool) -> Self {
        self.draining |= leaving;
        self
    }
}

/// Has an agent build the templates of the VMs of these resources, in the background.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct PrepareTemplates {
    pub resources: Vec<ResourceLimits>,
}

/// Drains an agent: its VMs get `deadline_seconds` to go idle before their hosts are stopped.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Drain {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_seconds: Option<u64>,
}
