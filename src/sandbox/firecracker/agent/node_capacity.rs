//! What the node has left for VMs, logged for charts and alerts.

use std::{path::Path, sync::Arc, time::Duration};

use anyhow::Result;

use super::{config::AgentConfig, parked};
use crate::sandbox::firecracker::api::Inventory;

pub(super) const INTERVAL: Duration = Duration::from_secs(30);

const HUGE_PAGES: &str = "/sys/kernel/mm/hugepages/hugepages-2048kB";
const HUGE_PAGE_MIB: u64 = 2;

/// Reads the disk off the agent's loop, which keeps reaping VMs meanwhile.
pub(super) fn report(config: Arc<AgentConfig>, inventory: Inventory) {
    tokio::task::spawn_blocking(move || {
        if let Err(error) = log(&config, &inventory) {
            tracing::warn!(error = %format!("{error:#}"), "node capacity not reported");
        }
    });
}

fn log(config: &AgentConfig, inventory: &Inventory) -> Result<()> {
    let (disk_total_bytes, disk_used_bytes) = disk(&config.directory)?;
    tracing::info!(
        event = "firecracker_node_capacity",
        node = %inventory.node,
        memory_mib = inventory.memory_mib,
        used_mib = inventory.used_mib,
        held_mib = inventory.held_mib,
        vm_held_mib = %serde_json::to_string(&inventory.vm_held_mib)?,
        vms = inventory.vms.len(),
        free_slots = (config.slots as usize).saturating_sub(inventory.vms.len()),
        huge_pages_total_mib = huge_pages("nr_hugepages") * HUGE_PAGE_MIB,
        huge_pages_free_mib = huge_pages("free_hugepages") * HUGE_PAGE_MIB,
        disk_total_bytes,
        disk_used_bytes,
        parked_bytes = parked::held_bytes(&config.parked())?,
    );
    Ok(())
}

fn disk(directory: &Path) -> Result<(u64, u64)> {
    let disk = nix::sys::statvfs::statvfs(directory)?;
    let block = disk.fragment_size();
    let total = u64::from(disk.blocks()) * block;
    let free = u64::from(disk.blocks_available()) * block;
    Ok((total, total.saturating_sub(free)))
}

/// 0 on a node without huge pages.
fn huge_pages(counter: &str) -> u64 {
    std::fs::read_to_string(Path::new(HUGE_PAGES).join(counter))
        .ok()
        .and_then(|pages| pages.trim().parse().ok())
        .unwrap_or(0)
}
