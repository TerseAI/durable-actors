//! What the node has left for VMs, logged for charts and alerts.

use std::{os::unix::fs::MetadataExt, path::Path, sync::Arc, time::Duration};

use anyhow::Result;

use super::{config::AgentConfig, disks::SCRATCH, jail::CGROUP_PARENT, parked};
use crate::sandbox::firecracker::api::Inventory;

pub(super) const INTERVAL: Duration = Duration::from_secs(30);

const HUGE_PAGES: &str = "/sys/kernel/mm/hugepages/hugepages-2048kB";
const HUGE_PAGE_MIB: u64 = 2;
const MEMORY: &str = "/proc/meminfo";
const CGROUPS: &str = "/sys/fs/cgroup";

/// Reads the disk off the agent's loop, which keeps reaping VMs meanwhile.
pub(super) fn report(config: Arc<AgentConfig>, inventory: Inventory) {
    tokio::task::spawn_blocking(move || {
        if let Err(error) = log(&config, &inventory) {
            tracing::warn!(error = %format!("{error:#}"), "node capacity not reported");
        }
    });
}

/// 4 KiB guest pages come from the node's ordinary memory, which is what it has beside its pool
/// of 2 MiB pages, and are counted by the cgroup above every VM's.
fn log(config: &AgentConfig, inventory: &Inventory) -> Result<()> {
    let (disk_total_bytes, disk_used_bytes) = disk(&config.directory)?;
    let memory = std::fs::read_to_string(MEMORY).unwrap_or_default();
    tracing::info!(
        event = "firecracker_node_capacity",
        node = %inventory.node,
        memory_mib = inventory.memory_mib,
        used_mib = inventory.used_mib,
        held_mib = inventory.held_mib,
        pool_mib = inventory.pool_mib,
        overcommit = config.memory_overcommit,
        reserve_mib = inventory.reserve_mib,
        soft_full = inventory.short(),
        vm_held_mib = %serde_json::to_string(&inventory.vm_held_mib)?,
        vms = inventory.vms.len(),
        free_slots = (config.slots as usize).saturating_sub(inventory.vms.len()),
        huge_pages_total_mib = huge_pages("nr_hugepages") * HUGE_PAGE_MIB,
        huge_pages_free_mib = huge_pages("free_hugepages") * HUGE_PAGE_MIB,
        guest_pages = config.guest_pages.as_str(),
        node_memory_mib = kib(&memory, "MemTotal").unwrap_or(0) >> 10,
        node_memory_available_mib = kib(&memory, "MemAvailable").unwrap_or(0) >> 10,
        vms_memory_mib = vms_memory_bytes() >> 20,
        disk_total_bytes,
        disk_used_bytes,
        parked_bytes = parked::held_bytes(&config.parked())?,
        scratch_bytes = scratch_bytes(&config.jails()),
        disk_short = inventory.disk_short,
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

/// What the VMs' scratch disks hold of the node's disk: each is sparse past what its guest wrote.
fn scratch_bytes(jails: &Path) -> u64 {
    let Ok(jails) = std::fs::read_dir(jails.join("firecracker")) else {
        return 0;
    };
    jails
        .flatten()
        .filter_map(|jail| {
            jail.path()
                .join("root")
                .join(SCRATCH)
                .symlink_metadata()
                .ok()
        })
        .filter(|disk| disk.is_file())
        .map(|disk| disk.blocks() * 512)
        .sum()
}

/// A line of `/proc/meminfo`, such as `MemAvailable:   123456 kB`.
fn kib(memory: &str, name: &str) -> Option<u64> {
    let line = memory.lines().find_map(|line| line.strip_prefix(name))?;
    let value = line.strip_prefix(':')?.split_whitespace().next()?;
    value.parse().ok()
}

/// What the VMs' processes hold of the node's ordinary memory, guest memory of 4 KiB pages
/// included; 2 MiB pages are not counted here.
fn vms_memory_bytes() -> u64 {
    let current = Path::new(CGROUPS)
        .join(CGROUP_PARENT)
        .join("memory.current");
    std::fs::read_to_string(current)
        .ok()
        .and_then(|bytes| bytes.trim().parse().ok())
        .unwrap_or(0)
}

/// 0 on a node without huge pages.
fn huge_pages(counter: &str) -> u64 {
    std::fs::read_to_string(Path::new(HUGE_PAGES).join(counter))
        .ok()
        .and_then(|pages| pages.trim().parse().ok())
        .unwrap_or(0)
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/node_capacity.rs"]
mod tests;
