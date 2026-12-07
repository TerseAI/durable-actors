//! Names the failure of a call whose executor the kernel killed for memory. The host outlives
//! the executor, so it can tell the caller why its call got no reply.

use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use tokio::sync::watch;

use crate::actor::{
    ActorDatabase, ActorExecutor, ActorInvocationFailure, ActorMethodInvocation,
    ActorMethodOutcome, ActorSocketInvocation, ActorSocketOutcome,
};

use super::executor_cgroup::ExecutorCgroup;

pub(crate) const OUT_OF_MEMORY: &str = "out_of_memory";

/// How many processes the kernel has killed for memory, or `None` where it does not say.
pub(super) trait MemoryKills: Send + Sync {
    fn count(&self) -> Option<u64>;
}

/// The kills in the executor's memory cgroup, which holds the actor's limit. Without one it
/// counts every kill of the kernel. gVisor has neither counter, and a failed call there keeps its
/// own error.
pub(super) struct KernelMemoryKills {
    cgroup: Option<ExecutorCgroup>,
}

impl KernelMemoryKills {
    pub(super) fn new(cgroup: Option<ExecutorCgroup>) -> Self {
        Self { cgroup }
    }
}

impl MemoryKills for KernelMemoryKills {
    fn count(&self) -> Option<u64> {
        let counters = match &self.cgroup {
            Some(cgroup) => cgroup.memory_events(),
            None => std::fs::read_to_string("/proc/vmstat").ok(),
        };
        kill_count(&counters?)
    }
}

pub(super) struct MemoryWatchedExecutor {
    executor: Arc<dyn ActorExecutor>,
    kills: Arc<dyn MemoryKills>,
    kills_at_start: Option<u64>,
    limit_mib: Option<u32>,
}

impl MemoryWatchedExecutor {
    pub(super) fn new(
        executor: Arc<dyn ActorExecutor>,
        kills: Arc<dyn MemoryKills>,
        limit_mib: Option<u32>,
    ) -> Self {
        Self {
            kills_at_start: kills.count(),
            executor,
            kills,
            limit_mib,
        }
    }

    fn failure(&self) -> Option<ActorInvocationFailure> {
        killed_for_memory(self.kills_at_start, self.kills.count()).then(|| ActorInvocationFailure {
            code: OUT_OF_MEMORY.into(),
            message: message(self.limit_mib),
        })
    }
}

#[async_trait]
impl ActorExecutor for MemoryWatchedExecutor {
    fn supports(&self, actor_name: &str) -> bool {
        self.executor.supports(actor_name)
    }

    fn invocation_admission(&self) -> Option<watch::Receiver<()>> {
        self.executor.invocation_admission()
    }

    async fn hydrate(&self, request_id: String, database: Arc<dyn ActorDatabase>) -> Result<()> {
        self.executor.hydrate(request_id, database).await
    }

    fn resident(&self) -> Option<bool> {
        self.executor.resident()
    }

    fn residency_changes(&self) -> Option<watch::Receiver<()>> {
        self.executor.residency_changes()
    }

    async fn invoke(
        &self,
        invocation: ActorMethodInvocation,
        database: Arc<dyn ActorDatabase>,
    ) -> Result<ActorMethodOutcome> {
        match self.executor.invoke(invocation, database).await {
            Err(error) => self.failure().map(ActorMethodOutcome::Failed).ok_or(error),
            outcome => outcome,
        }
    }

    async fn handle_socket(
        &self,
        invocation: ActorSocketInvocation,
        database: Arc<dyn ActorDatabase>,
    ) -> Result<ActorSocketOutcome> {
        match self.executor.handle_socket(invocation, database).await {
            Err(error) => self.failure().map(ActorSocketOutcome::Failed).ok_or(error),
            outcome => outcome,
        }
    }

    async fn evict(&self, graceful: bool, database: Arc<dyn ActorDatabase>) -> Result<()> {
        self.executor.evict(graceful, database).await
    }
}

fn killed_for_memory(at_start: Option<u64>, now: Option<u64>) -> bool {
    matches!((at_start, now), (Some(at_start), Some(now)) if now > at_start)
}

fn message(limit_mib: Option<u32>) -> String {
    let limit = match limit_mib {
        Some(limit) => format!("its {limit} MiB memory limit"),
        None => "the memory of its sandbox".into(),
    };
    format!("the actor exceeded {limit} and was stopped")
}

/// `/proc/vmstat` and a cgroup's `memory.events` both count kills on an `oom_kill` line.
fn kill_count(counters: &str) -> Option<u64> {
    counters
        .lines()
        .find_map(|line| line.strip_prefix("oom_kill "))?
        .trim()
        .parse()
        .ok()
}

#[cfg(test)]
#[path = "../../tests/unit/host/out_of_memory.rs"]
mod tests;
