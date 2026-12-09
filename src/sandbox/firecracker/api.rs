use serde::{Deserialize, Serialize};

use crate::{
    actor::ActorKey,
    sandbox::{ResourceLimits, secrets::CustomerSecrets},
};

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CreateVm {
    pub name: String,
    pub actor: ActorKey,
    pub resources: ResourceLimits,
    #[serde(default)]
    pub reserve_cpu: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    #[serde(default, skip_serializing_if = "CustomerSecrets::is_empty")]
    pub secrets: CustomerSecrets,
}

impl CreateVm {
    pub fn reserved_cpu_millis(&self) -> u64 {
        match self.reserve_cpu {
            true => u64::from(self.resources.cpu_millis),
            false => 0,
        }
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Inventory {
    pub node: String,
    /// Changes when the sandboxd restarts, and with it the size snapshots it holds.
    pub instance: String,
    pub memory_mib: u64,
    pub used_mib: u64,
    pub cpu_millis: u64,
    pub reserved_cpu_millis: u64,
    pub vms: Vec<String>,
    #[serde(default)]
    pub draining: bool,
    #[serde(default)]
    pub stopping: bool,
}

impl Inventory {
    pub fn fits(&self, memory_mib: u64, cpu_millis: u64) -> bool {
        self.free_mib() >= memory_mib
            && self.cpu_millis.saturating_sub(self.reserved_cpu_millis) >= cpu_millis
    }

    pub fn free_mib(&self) -> u64 {
        match self.draining {
            true => 0,
            false => self.memory_mib.saturating_sub(self.used_mib),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct PrepareSizes {
    pub resources: Vec<ResourceLimits>,
}
