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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secret_refs: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct BuildSnapshot {
    pub project_id: String,
    pub code: String,
    pub secret_refs: Vec<String>,
    #[serde(default, skip_serializing_if = "CustomerSecrets::is_empty")]
    pub secrets: CustomerSecrets,
    pub resources: ResourceLimits,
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
    pub memory_mib: u64,
    pub used_mib: u64,
    pub cpu_millis: u64,
    pub reserved_cpu_millis: u64,
    pub vms: Vec<String>,
    #[serde(default)]
    pub draining: bool,
    #[serde(default)]
    pub stopping: bool,
    #[serde(default)]
    pub runtime: Option<String>,
    #[serde(default)]
    pub uncapped_vcpus: u32,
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

/// How the guest's reply says the host itself failed, not the guest or its connection.
pub(crate) const HOST_FAILED: &str = "the host failed";

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct PrepareSizes {
    pub resources: Vec<ResourceLimits>,
}
