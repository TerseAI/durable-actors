use serde::{Deserialize, Serialize};

use crate::sandbox::ResourceLimits;

/// Guest kernel, init, the host and the executor's runtime on top of what the actor may use.
const GUEST_OVERHEAD_MIB: u32 = 128;
const MEMORY_STEP_MIB: u32 = 128;

/// A snapshot keeps both, so each size has its own size snapshot; an exact CPU limit is a cgroup.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct VmSize {
    pub vcpus: u32,
    pub memory_mib: u32,
}

impl VmSize {
    pub fn of(resources: &ResourceLimits) -> Self {
        let cpu = resources.cpu_limit_millis.unwrap_or(resources.cpu_millis);
        let memory = memory_limit_mib(resources);
        Self {
            vcpus: cpu.div_ceil(1000).max(1),
            memory_mib: (memory + GUEST_OVERHEAD_MIB).div_ceil(MEMORY_STEP_MIB) * MEMORY_STEP_MIB,
        }
    }

    pub fn uncapped(mut self, resources: &ResourceLimits, vcpus: u32) -> Self {
        if resources.cpu_limit_millis.is_none() {
            self.vcpus = self.vcpus.max(vcpus);
        }
        self
    }

    pub fn key(self) -> String {
        format!("v{}-m{}", self.vcpus, self.memory_mib)
    }

    pub fn from_key(key: &str) -> Option<Self> {
        let (vcpus, memory_mib) = key.strip_prefix('v')?.split_once("-m")?;
        Some(Self {
            vcpus: vcpus.parse().ok()?,
            memory_mib: memory_mib.parse().ok()?,
        })
    }
}

pub(crate) fn executor_memory_max_bytes(resources: &ResourceLimits) -> u64 {
    u64::from(memory_limit_mib(resources)) << 20
}

fn memory_limit_mib(resources: &ResourceLimits) -> u32 {
    resources
        .memory_limit_mib
        .unwrap_or(resources.memory_mib)
        .max(resources.memory_mib)
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/firecracker/size.rs"]
mod tests;
