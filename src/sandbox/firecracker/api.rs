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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    #[serde(default, skip_serializing_if = "CustomerSecrets::is_empty")]
    pub secrets: CustomerSecrets,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Inventory {
    pub node: String,
    pub memory_mib: u64,
    pub used_mib: u64,
    pub vms: Vec<String>,
    #[serde(default)]
    pub draining: bool,
}

impl Inventory {
    pub fn free_mib(&self) -> u64 {
        match self.draining {
            true => 0,
            false => self.memory_mib.saturating_sub(self.used_mib),
        }
    }

    /// A sandboxd whose pod is being deleted takes no new VMs, whatever it reports.
    pub fn leaving(mut self, leaving: bool) -> Self {
        self.draining |= leaving;
        self
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Drain {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_seconds: Option<u64>,
}
