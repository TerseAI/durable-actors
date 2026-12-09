//! The executor joins the actor's memory cgroup once warm, so startup isn't charged to the actor.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use tokio::process::Child;

pub(super) struct ExecutorCgroup(pub(super) PathBuf);

impl ExecutorCgroup {
    pub(super) fn from_env() -> Option<Self> {
        std::env::var_os("DURABLE_ACTORS_EXECUTOR_CGROUP").map(|path| Self(path.into()))
    }

    pub(super) fn admit(&self, executor: &Child) -> Result<()> {
        let process = executor.id().context("the executor exited")?;
        std::fs::write(self.0.join("cgroup.procs"), process.to_string())
            .context("move the executor into the actor's cgroup")
    }

    pub(super) fn oom_kills(&self) -> u64 {
        oom_kills(&self.0)
    }
}

pub(crate) fn oom_kills(cgroup: &Path) -> u64 {
    std::fs::read_to_string(cgroup.join("memory.events"))
        .ok()
        .and_then(|events| {
            events
                .lines()
                .find_map(|line| line.strip_prefix("oom_kill "))
                .and_then(|count| count.trim().parse().ok())
        })
        .unwrap_or(0)
}

#[cfg(test)]
#[path = "../../tests/unit/host/executor_cgroup.rs"]
mod tests;
