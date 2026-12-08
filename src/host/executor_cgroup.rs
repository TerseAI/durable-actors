//! The memory cgroup a microVM's init keeps for the actor. The executor starts beside the host and
//! is moved into it once warm, so the actor's memory limit counts what the executor allocates from
//! then on and leaves out its own start and the host. Hosts elsewhere have none.

use std::path::PathBuf;

use anyhow::{Context, Result};
use tokio::process::Child;

pub(super) struct ExecutorCgroup(PathBuf);

impl ExecutorCgroup {
    pub(super) fn from_env() -> Option<Self> {
        std::env::var_os("DURABLE_ACTORS_EXECUTOR_CGROUP").map(|path| Self(path.into()))
    }

    /// Moves `executor` into the cgroup. What it holds already stays charged to the cgroup it
    /// leaves.
    pub(super) fn admit(&self, executor: &Child) -> Result<()> {
        let process = executor.id().context("the executor exited")?;
        std::fs::write(self.0.join("cgroup.procs"), process.to_string())
            .context("move the executor into the actor's cgroup")
    }

    /// The cgroup's `memory.events`, which count the kernel's memory kills in it.
    pub(super) fn memory_events(&self) -> Option<String> {
        std::fs::read_to_string(self.0.join("memory.events")).ok()
    }
}

#[cfg(test)]
#[path = "../../tests/unit/host/executor_cgroup.rs"]
mod tests;
