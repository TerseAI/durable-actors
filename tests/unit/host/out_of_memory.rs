use std::sync::atomic::{AtomicU64, Ordering};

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

/// Reports one more kill after `kills_after` reads, as the kernel does once it kills the executor.
struct Kills {
    readable: bool,
    reads: AtomicU64,
    kills_after: u64,
}

impl MemoryKills for Kills {
    fn count(&self) -> Option<u64> {
        let read = self.reads.fetch_add(1, Ordering::SeqCst);
        self.readable
            .then_some(3 + u64::from(read >= self.kills_after))
    }
}

async fn invoke(kills: Kills, limit_mib: Option<u32>) -> Result<ActorMethodOutcome> {
    let executor =
        MemoryWatchedExecutor::new(Arc::new(DisconnectedExecutor), Arc::new(kills), limit_mib);
    let invocation = ActorMethodInvocation {
        request_id: "request-1".into(),
        method: "grow".into(),
        args: Default::default(),
        caller: None,
    };
    executor.invoke(invocation, Arc::new(UnusedDatabase)).await
}

fn kills(readable: bool, kills_after: u64) -> Kills {
    Kills {
        readable,
        reads: AtomicU64::new(0),
        kills_after,
    }
}

#[tokio::test]
async fn a_call_lost_to_a_memory_kill_fails_as_out_of_memory() -> Result<()> {
    let ActorMethodOutcome::Failed(failure) = invoke(kills(true, 1), Some(256)).await? else {
        anyhow::bail!("expected a failed outcome");
    };
    assert_eq!(failure.code, "out_of_memory");
    assert_eq!(
        failure.message,
        "the actor exceeded its 256 MiB memory limit and was stopped"
    );
    Ok(())
}

#[test]
fn an_actor_without_a_limit_exceeded_its_sandbox() {
    assert_eq!(
        message(None),
        "the actor exceeded the memory of its sandbox and was stopped"
    );
}

#[tokio::test]
async fn a_call_lost_without_a_memory_kill_keeps_its_error() {
    for kills in [kills(true, u64::MAX), kills(false, 1)] {
        let error = invoke(kills, Some(256)).await.unwrap_err();
        assert!(error.to_string().contains("disconnected before replying"));
    }
}

#[test]
fn reads_the_kernel_kill_counter() {
    assert_eq!(kill_count("nr_free_pages 1\noom_kill 2\n"), Some(2));
    assert_eq!(kill_count("nr_free_pages 1\n"), None);
}

#[test]
fn reads_the_kill_counter_of_a_memory_cgroup() {
    let events = "low 0\nhigh 0\nmax 4\noom 1\noom_kill 1\noom_group_kill 1\n";
    assert_eq!(kill_count(events), Some(1));
}
