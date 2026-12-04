use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::control_plane::scheduler::{MAX_RETRIES, deliver};

fn actor() -> ActorKey {
    ActorKey {
        project_id: "project".into(),
        actor_name: "Counter".into(),
        actor_id: "one".into(),
    }
}

fn task(id: &str) -> BackgroundTask {
    BackgroundTask {
        id: id.into(),
        method: "reindex".into(),
        args: vec![serde_json::json!("doc")].into(),
        delay_ms: 0,
    }
}

async fn with_each_store(test: impl AsyncFn(&dyn TaskStore) -> Result<()>) -> Result<()> {
    test(&MemoryTaskStore::default()).await?;
    test(&SqliteTaskStore::open(":memory:".into()).await?).await?;
    crate::postgres::testing::with_postgres(async |database| {
        test(&PostgresTaskStore::new(PostgresDatabase::lazy(
            &database.url,
        )?))
        .await
    })
    .await
}

#[tokio::test]
async fn due_tasks_are_claimed_once_with_their_method_and_arguments() -> Result<()> {
    with_each_store(async |store| {
        store.add(&actor(), &task("a"), 100).await?;
        store.add(&actor(), &task("b"), 200).await?;

        assert!(store.claim_due(99, 0, 100).await?.is_empty());
        let claimed = store.claim_due(100, 0, 100).await?;
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].id, "a");
        assert_eq!(claimed[0].method, "reindex");
        assert_eq!(claimed[0].args, task("a").args);
        assert!(store.claim_due(150, 99, 100).await?.is_empty());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn finished_and_cancelled_tasks_are_gone() -> Result<()> {
    with_each_store(async |store| {
        store.add(&actor(), &task("a"), 100).await?;
        store.add(&actor(), &task("b"), 100).await?;
        store.cancel(&actor(), "b").await?;
        let claimed = store.claim_due(100, 0, 100).await?.remove(0);

        store.finish(&claimed).await?;

        assert!(store.claim_due(1_000, 1_000, 100).await?.is_empty());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn retries_reschedule_the_task_and_count_attempts() -> Result<()> {
    with_each_store(async |store| {
        store.add(&actor(), &task("a"), 100).await?;
        let claimed = store.claim_due(100, 0, 100).await?.remove(0);

        store.retry(&claimed, 300).await?;

        assert!(store.claim_due(299, 0, 100).await?.is_empty());
        assert_eq!(store.claim_due(300, 0, 100).await?[0].retry_count, 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn an_actor_holds_a_bounded_number_of_pending_tasks() -> Result<()> {
    let store = MemoryTaskStore::default();
    for index in 0..MAX_PENDING {
        store.add(&actor(), &task(&index.to_string()), 100).await?;
    }

    assert!(store.add(&actor(), &task("extra"), 100).await.is_err());
    Ok(())
}

#[tokio::test]
async fn a_failed_delivery_is_retried_until_the_task_is_abandoned() -> Result<()> {
    let store = MemoryTaskStore::default();
    let delivery = Failing::default();
    store.add(&actor(), &task("a"), 0).await?;

    for _ in 0..=MAX_RETRIES {
        let claimed = store.claim_due(i64::MAX, 0, 1).await?.remove(0);
        deliver(&store, &delivery, &claimed).await;
    }

    assert_eq!(delivery.0.load(Ordering::SeqCst), 7);
    assert!(store.claim_due(i64::MAX, 0, 1).await?.is_empty());
    Ok(())
}

#[derive(Default)]
struct Failing(AtomicUsize);

#[async_trait]
impl Delivery<ClaimedTask> for Failing {
    async fn attempt(&self, _task: &ClaimedTask) -> Result<()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        anyhow::bail!("handler failed")
    }
}
