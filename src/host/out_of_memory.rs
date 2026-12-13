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

pub(super) struct MemoryWatchedExecutor {
    executor: Arc<dyn ActorExecutor>,
    cgroup: ExecutorCgroup,
    kills_at_start: u64,
    limit_mib: Option<u32>,
}

impl MemoryWatchedExecutor {
    pub(super) fn new(
        executor: Arc<dyn ActorExecutor>,
        cgroup: ExecutorCgroup,
        limit_mib: Option<u32>,
    ) -> Self {
        Self {
            kills_at_start: cgroup.oom_kills(),
            executor,
            cgroup,
            limit_mib,
        }
    }

    fn failure(&self) -> Option<ActorInvocationFailure> {
        (self.cgroup.oom_kills() > self.kills_at_start).then(|| ActorInvocationFailure {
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

fn message(limit_mib: Option<u32>) -> String {
    let limit = match limit_mib {
        Some(limit) => format!("its {limit} MiB memory limit"),
        None => "the memory of its sandbox".into(),
    };
    format!("the actor exceeded {limit} and was stopped")
}

#[cfg(test)]
#[path = "../../tests/unit/host/out_of_memory.rs"]
mod tests;
