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
    #[serde(default)]
    pub stopping: bool,
    #[serde(default)]
    pub disk_short: bool,
}

impl Inventory {
    /// A node short of disk takes no VM, so all its memory counts as used.
    pub fn load_mib(&self) -> u64 {
        match self.disk_short {
            true => self.memory_mib,
            false => self.used_mib,
        }
    }

    pub fn free_mib(&self) -> u64 {
        match self.draining || self.disk_short {
            true => 0,
            false => self.memory_mib.saturating_sub(self.used_mib),
        }
    }
}
