use super::*;
use crate::bucket::{BucketObject, Payload};
use anyhow::Result;

const SNAPSHOT: &str = "durable-actors/v3/snapshots/63/cHJvamVjdA/Q291bnRlcg/aWQ/000000000000000000000000000000a1/42.json";

fn snapshot() -> SnapshotRef {
    SnapshotRef {
        object: SNAPSHOT.into(),
        state_version: 42,
        request_id: "request-42".into(),
        digest: "digest".into(),
    }
}

fn actor() -> ActorKey {
    ActorKey {
        project_id: "project".into(),
        actor_name: "Counter".into(),
        actor_id: "id".into(),
    }
}

/// A bucket whose uploads never finish.
struct Stuck(std::sync::atomic::AtomicBool);

#[async_trait::async_trait]
impl Bucket for Stuck {
    async fn get(&self, _: &str) -> Result<Option<BucketObject>> {
        Ok(None)
    }
    async fn range(&self, _: &str, _: u64, _: u64) -> Result<Option<BucketObject>> {
        Ok(None)
    }
    async fn compare_and_swap(&self, _: &str, _: Option<i64>, _: Payload) -> Result<bool> {
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        std::future::pending().await
    }
    async fn list(&self, _: &str) -> Result<Vec<String>> {
        Ok(Vec::new())
    }
}

#[tokio::test]
async fn a_host_takes_its_file_back_once_copied_and_the_upload_goes_on() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let parked = directory.path().join("actor.sqlite");
    std::fs::write(&parked, b"pages")?;
    let bucket = Arc::new(Stuck(Default::default()));
    let uploads = BaseUploads::new(Some(bucket.clone()), directory.path().join("staging"));
    uploads
        .start(&actor(), parked.clone(), snapshot(), 7, None, None)
        .await;
    copied(&uploads).await?;
    // The host rewrites its file; the upload reads its own copy.
    std::fs::write(&parked, b"other pages")?;
    while !bucket.0.load(std::sync::atomic::Ordering::SeqCst) {
        tokio::task::yield_now().await;
    }
    let copies: Vec<_> = std::fs::read_dir(directory.path().join("staging"))?.collect();
    assert_eq!(copies.len(), 1);
    assert_eq!(std::fs::read(copies[0].as_ref().unwrap().path())?, b"pages");
    Ok(())
}

#[tokio::test]
async fn a_new_park_leaves_an_upload_with_its_copy_running() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let parked = directory.path().join("actor.sqlite");
    std::fs::write(&parked, b"pages")?;
    let bucket = Arc::new(Stuck(Default::default()));
    let uploads = BaseUploads::new(Some(bucket.clone()), directory.path().join("staging"));
    uploads
        .start(&actor(), parked.clone(), snapshot(), 7, None, None)
        .await;
    copied(&uploads).await?;

    std::fs::write(&parked, b"newer pages")?;
    uploads
        .start(&actor(), parked, snapshot(), 8, None, None)
        .await;

    let copies: Vec<_> = std::fs::read_dir(directory.path().join("staging"))?.collect();
    assert_eq!(copies.len(), 1);
    assert_eq!(std::fs::read(copies[0].as_ref().unwrap().path())?, b"pages");
    Ok(())
}

#[tokio::test]
async fn an_upload_waiting_for_a_permit_is_dropped_before_it_copies() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let bucket = Arc::new(Stuck(Default::default()));
    let uploads = BaseUploads::new(Some(bucket), directory.path().join("staging"));
    let busy = uploads
        .permits
        .clone()
        .acquire_many_owned(CONCURRENT_UPLOADS as u32)
        .await?;
    let parked = directory.path().join("actor.sqlite");
    std::fs::write(&parked, b"pages")?;
    uploads
        .start(&actor(), parked, snapshot(), 7, None, None)
        .await;

    assert!(uploads.release(&actor()).await.is_none());
    drop(busy);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    assert!(!directory.path().join("staging").exists());
    Ok(())
}

#[tokio::test]
async fn a_copy_reads_the_parked_file_even_after_a_host_moves_it() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let bucket = Arc::new(Stuck(Default::default()));
    let uploads = BaseUploads::new(Some(bucket), directory.path().join("staging"));
    let busy = uploads
        .permits
        .clone()
        .acquire_many_owned(CONCURRENT_UPLOADS as u32)
        .await?;
    let parked = directory.path().join("actor.sqlite");
    std::fs::write(&parked, b"pages")?;
    uploads
        .start(&actor(), parked.clone(), snapshot(), 7, None, None)
        .await;

    std::fs::rename(&parked, directory.path().join("slot.sqlite"))?;
    drop(busy);
    copied(&uploads).await?;

    let copies: Vec<_> = std::fs::read_dir(directory.path().join("staging"))?.collect();
    assert_eq!(std::fs::read(copies[0].as_ref().unwrap().path())?, b"pages");
    Ok(())
}

#[tokio::test]
async fn a_symlinked_parked_file_is_not_copied() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let other = directory.path().join("other.sqlite");
    std::fs::write(&other, b"another actor's pages")?;
    let parked = directory.path().join("actor.sqlite");
    std::os::unix::fs::symlink(&other, &parked)?;

    assert!(parked_file(&parked).is_err());
    Ok(())
}

#[tokio::test]
async fn an_upload_with_the_host_is_stored_before_it_returns() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let parked = directory.path().join("actor.sqlite");
    std::fs::write(&parked, b"pages")?;
    let bucket = Arc::new(crate::bucket::FileBucket::new(
        directory.path().join("bucket"),
    )?);
    let archive = bucket.clone() as Arc<dyn Bucket>;

    let opened = Box::pin(async { Ok(archive) });
    upload_within(Duration::from_secs(5), opened, &parked, &snapshot(), 7).await;

    let key = crate::bucket::base_key(&snapshot(), 7, 5)?;
    assert!(bucket.get(&key).await?.is_some());
    Ok(())
}

#[tokio::test]
async fn an_upload_with_the_host_gives_up_after_its_budget() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let parked = directory.path().join("actor.sqlite");
    std::fs::write(&parked, b"pages")?;
    let bucket = Arc::new(Stuck(Default::default()));
    let archive = bucket.clone() as Arc<dyn Bucket>;

    let opened = Box::pin(async { Ok(archive) });
    upload_within(Duration::from_millis(20), opened, &parked, &snapshot(), 7).await;

    assert!(bucket.0.load(std::sync::atomic::Ordering::SeqCst));
    Ok(())
}

#[tokio::test]
async fn a_database_too_large_to_upload_with_the_host_is_skipped() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let parked = directory.path().join("actor.sqlite");
    let budget = Duration::from_secs(5);
    std::fs::File::create(&parked)?.set_len(max_upload_bytes(budget) + 1)?;
    let bucket = Arc::new(Stuck(Default::default()));
    let archive = bucket.clone() as Arc<dyn Bucket>;

    let opened = Box::pin(async { Ok(archive) });
    upload_within(budget, opened, &parked, &snapshot(), 7).await;

    assert!(!bucket.0.load(std::sync::atomic::Ordering::SeqCst));
    Ok(())
}

/// Waits until the actor's upload has its copy.
async fn copied(uploads: &BaseUploads) -> Result<()> {
    let mut stage = uploads.running.lock().await[&super::super::actor_digest(&actor())]
        .stage
        .clone();
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        stage.wait_for(|stage| *stage == Stage::Copied),
    )
    .await??;
    Ok(())
}

#[test]
fn an_upload_budget_covers_what_the_slowest_transfer_moves_in_it() {
    assert_eq!(max_upload_bytes(Duration::from_secs(8)), 256 << 20);
    assert!(max_upload_bytes(Duration::from_secs(300)) >= 10_000_000_000);
}
