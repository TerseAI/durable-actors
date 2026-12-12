use super::*;
use crate::actor::{DatabaseCall, DatabaseResult, RowSink};

struct UnusedDatabase;

#[async_trait]
impl ActorDatabase for UnusedDatabase {
    async fn call(&self, _: DatabaseCall, _: Box<dyn RowSink>) -> Result<DatabaseResult> {
        anyhow::bail!("unexpected database call in test")
    }
}

struct DisconnectedExecutor;

#[async_trait]
impl ActorExecutor for DisconnectedExecutor {
    fn supports(&self, _: &str) -> bool {
        true
    }

    async fn invoke(
        &self,
        _: ActorMethodInvocation,
        _: Arc<dyn ActorDatabase>,
    ) -> Result<ActorMethodOutcome> {
        anyhow::bail!("customer actor executor disconnected before replying")
    }
}

async fn invoke_with_kills(kills: u64) -> Result<ActorMethodOutcome> {
    let cgroup = tempfile::tempdir()?;
    let events = cgroup.path().join("memory.events");
    std::fs::write(&events, "oom_kill 3\n")?;
    let executor = MemoryWatchedExecutor::new(
        Arc::new(DisconnectedExecutor),
        ExecutorCgroup(cgroup.path().into()),
        Some(256),
    );
    std::fs::write(&events, format!("oom_kill {}\n", 3 + kills))?;
    let invocation = ActorMethodInvocation {
        request_id: "request-1".into(),
        method: "grow".into(),
        args: Default::default(),
        caller: None,
    };
    executor.invoke(invocation, Arc::new(UnusedDatabase)).await
}

#[tokio::test]
async fn a_call_lost_to_a_memory_kill_fails_as_out_of_memory() -> Result<()> {
    let ActorMethodOutcome::Failed(failure) = invoke_with_kills(1).await? else {
        anyhow::bail!("expected a failed outcome");
    };
    assert_eq!(failure.code, "out_of_memory");
    assert_eq!(
        failure.message,
        "the actor exceeded its 256 MiB memory limit and was stopped"
    );
    Ok(())
}

#[tokio::test]
async fn a_call_lost_without_a_memory_kill_keeps_its_error() {
    let error = invoke_with_kills(0).await.unwrap_err();
    assert!(error.to_string().contains("disconnected before replying"));
}
