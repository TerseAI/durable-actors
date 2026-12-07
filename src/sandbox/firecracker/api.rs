//! What the control plane and a node's agent say to each other.

use serde::{Deserialize, Serialize};

use crate::{actor::ActorKey, sandbox::ResourceLimits};

/// Marks a created VM as the actor's suspended host, restored from its snapshot: the control
/// plane resumes it instead of assigning it.
pub(crate) const RESUMED_HEADER: &str = "x-firecracker-resumed";

/// Starts a VM for one actor: restored from the template of its size, with the actor's parked
/// database attached when this node holds one.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CreateVm {
    pub name: String,
    pub actor: ActorKey,
    pub resources: ResourceLimits,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Inventory {
    pub node: String,
    /// Memory the node gives VMs, and how much running VMs hold, at their full size.
    pub memory_mib: u64,
    pub used_mib: u64,
    pub vms: Vec<String>,
    /// A draining agent starts no VMs, so its node can be removed once its VMs are gone.
    pub draining: bool,
}

impl Inventory {
    pub fn free_mib(&self) -> u64 {
        if self.draining {
            0
        } else {
            self.memory_mib.saturating_sub(self.used_mib)
        }
    }
}
