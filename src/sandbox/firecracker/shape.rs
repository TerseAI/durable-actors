use serde::{Deserialize, Serialize};

use crate::sandbox::ResourceLimits;

/// Guest kernel and init memory on top of what the actor may use.
const GUEST_OVERHEAD_MIB: u32 = 128;
const MEMORY_STEP_MIB: u32 = 128;

/// The vCPUs and memory a VM boots with. A snapshot keeps both, so each shape has its own
/// template; the actor's exact CPU limit is a cgroup on the VM's process.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct VmShape {
    pub vcpus: u32,
    pub memory_mib: u32,
}

impl VmShape {
    pub fn of(resources: &ResourceLimits) -> Self {
        let cpu = resources.cpu_limit_millis.unwrap_or(resources.cpu_millis);
        let memory = resources
            .memory_limit_mib
            .unwrap_or(resources.memory_mib)
            .max(resources.memory_mib);
        Self {
            vcpus: cpu.div_ceil(1000).max(1),
            memory_mib: (memory + GUEST_OVERHEAD_MIB).div_ceil(MEMORY_STEP_MIB) * MEMORY_STEP_MIB,
        }
    }

    /// An actor with no CPU limit uses what the node has free, so its VM gets `vcpus` of the
    /// node's.
    pub fn uncapped(mut self, resources: &ResourceLimits, vcpus: u32) -> Self {
        if resources.cpu_limit_millis.is_none() {
            self.vcpus = self.vcpus.max(vcpus);
        }
        self
    }

    /// Names the shape's template directory.
    pub fn key(self) -> String {
        format!("v{}-m{}", self.vcpus, self.memory_mib)
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/firecracker/shape.rs"]
mod tests;
