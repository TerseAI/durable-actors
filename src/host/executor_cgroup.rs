//! A microVM's executor joins the actor's memory cgroup once warm, so the actor's limit leaves out
//! the executor's start and the host.

use std::path::PathBuf;

use anyhow::{Context, Result};
use tokio::process::Child;

pub(super) struct ExecutorCgroup(PathBuf);

impl ExecutorCgroup {
    pub(super) fn from_env() -> Option<Self> {
        std::env::var_os("DURABLE_ACTORS_EXECUTOR_CGROUP").map(|path| Self(path.into()))
    }

    pub(super) fn admit(&self, executor: &Child) -> Result<()> {
        let process = executor.id().context("the executor exited")?;
        std::fs::write(self.0.join("cgroup.procs"), process.to_string())
            .context("move the executor into the actor's cgroup")
    }

    pub(super) fn memory_events(&self) -> Option<String> {
        std::fs::read_to_string(self.0.join("memory.events")).ok()
    }
}

#[cfg(test)]
#[path = "../../tests/unit/host/executor_cgroup.rs"]
mod tests;
