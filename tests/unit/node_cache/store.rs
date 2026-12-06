use std::time::{Duration, SystemTime};

use super::*;

#[tokio::test]
async fn least_recently_used_files_are_evicted_past_capacity() -> Result<()> {
    let root = tempfile::tempdir()?;
    let store = DiskStore::open(root.path().into(), 8, u64::MAX).await?;
    for key in ["code/a", "code/b"] {
        insert(&store, key).await?;
    }
    assert!(store.get("code/a").await.is_some());

    insert(&store, "code/c").await?;

    assert!(store.get("code/a").await.is_some());
    assert!(store.get("code/b").await.is_none());
    assert!(!root.path().join("code/b").exists());
    assert_eq!(
        DiskStore::open(root.path().into(), 8, u64::MAX)
            .await?
            .existing()
            .await?
            .len(),
        2
    );
    Ok(())
}

#[tokio::test]
async fn an_entry_tracked_as_used_earlier_is_evicted_first() -> Result<()> {
    let root = tempfile::tempdir()?;
    let store = DiskStore::open(root.path().into(), 12, u64::MAX).await?;
    insert(&store, "code/a").await?;
    let an_hour_ago = SystemTime::now() - Duration::from_secs(3600);
    park(&store, "actors/handed-off", an_hour_ago).await?;
    insert(&store, "code/b").await?;

    insert(&store, "code/c").await?;

    assert!(!root.path().join("actors/handed-off").exists());
    assert!(store.get("code/a").await.is_some());
    Ok(())
}

#[tokio::test]
async fn parked_databases_expire_with_their_node_hints() -> Result<()> {
    let root = tempfile::tempdir()?;
    let store = DiskStore::open(root.path().into(), 1 << 20, u64::MAX).await?;
    let now = SystemTime::now();
    let expired = now - NODE_HINT_RETENTION - Duration::from_secs(1);
    park(&store, "actors/expired", expired).await?;
    park(&store, "actors/recent", now - Duration::from_secs(60)).await?;
    insert(&store, "code/old").await?;
    store.track("code/old", 4, expired).await;

    expire(&store.root, &store.index, now - NODE_HINT_RETENTION).await;

    assert!(!root.path().join("actors/expired").exists());
    assert!(root.path().join("actors/recent").exists());
    assert!(store.get("code/old").await.is_some());
    Ok(())
}

async fn insert(store: &DiskStore, key: &str) -> Result<()> {
    let staged = store.stage()?;
    std::fs::write(staged.path(), b"four")?;
    store.insert(key, staged, 4).await
}

async fn park(store: &DiskStore, key: &str, used: SystemTime) -> Result<()> {
    std::fs::create_dir_all(store.root.join(key))?;
    store.track(key, 4, used).await;
    Ok(())
}
