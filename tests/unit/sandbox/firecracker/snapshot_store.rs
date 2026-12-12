use std::{os::unix::fs::MetadataExt, sync::Arc};

use anyhow::Result;

use super::*;
use crate::bucket::FileBucket;

const MEMORY: u64 = 64 << 20;

fn snapshot(directory: &Path) -> Result<()> {
    std::fs::create_dir_all(directory)?;
    std::fs::write(directory.join("vmstate"), b"vmstate")?;
    let memory = File::create(directory.join("memory"))?;
    memory.set_len(MEMORY)?;
    memory.write_all_at(b"kernel", 0)?;
    memory.write_all_at(b"heap", 40 << 20)?;
    memory.write_all_at(&[7; 3 << 20], 50 << 20)?;
    Ok(())
}

#[test]
fn unpacked_memory_matches_and_stays_sparse() -> Result<()> {
    let root = tempfile::tempdir()?;
    snapshot(&root.path().join("built"))?;
    let packed = pack(&root.path().join("built"))?;
    let unpacked = root.path().join("unpacked");
    unpack(packed.as_slice(), &unpacked, 0o444)?;

    assert_eq!(std::fs::read(unpacked.join("vmstate"))?, b"vmstate");
    let memory = std::fs::read(unpacked.join("memory"))?;
    assert_eq!(memory, std::fs::read(root.path().join("built/memory"))?);
    let metadata = std::fs::metadata(unpacked.join("memory"))?;
    assert_eq!(metadata.len(), MEMORY);
    let built = std::fs::metadata(root.path().join("built/memory"))?;
    assert!(
        metadata.blocks() <= built.blocks() && metadata.blocks() * 512 < MEMORY / 2,
        "{} blocks, built {}",
        metadata.blocks(),
        built.blocks()
    );
    assert_eq!(metadata.mode() & 0o777, 0o444);
    Ok(())
}

#[tokio::test]
async fn a_published_size_is_fetched_by_another_node() -> Result<()> {
    let root = tempfile::tempdir()?;
    let bucket: Arc<dyn Bucket> = Arc::new(FileBucket::new(root.path().join("bucket"))?);
    let store = SnapshotStore::new(bucket.clone(), "release");
    let size = VmSize {
        vcpus: 2,
        memory_mib: 256,
    };
    let fetched = root.path().join("node-b/v2-m256");
    assert!(!store.fetch(size, &fetched, 0o400).await?);

    snapshot(&root.path().join("node-a"))?;
    store.publish(size, root.path().join("node-a")).await?;
    assert!(store.fetch(size, &fetched, 0o400).await?);
    assert_eq!(std::fs::read(fetched.join("vmstate"))?, b"vmstate");
    assert!(
        !SnapshotStore::new(bucket, "next")
            .fetch(size, &fetched, 0o400)
            .await?
    );
    Ok(())
}

#[tokio::test]
async fn hot_pages_recorded_on_one_node_reach_another() -> Result<()> {
    let root = tempfile::tempdir()?;
    let bucket: Arc<dyn Bucket> = Arc::new(FileBucket::new(root.path().join("bucket"))?);
    let store = SnapshotStore::new(bucket, "release");
    let size = VmSize {
        vcpus: 1,
        memory_mib: 256,
    };
    std::fs::create_dir_all(root.path().join("a"))?;
    std::fs::create_dir_all(root.path().join("b"))?;
    let (recorded, fetched) = (root.path().join("a/hot.v2"), root.path().join("b/hot.v2"));
    assert!(!store.fetch_hot(size, &fetched).await?);

    std::fs::write(&recorded, b"[0,2097152]")?;
    store.publish_hot(size, &recorded).await?;
    assert!(store.fetch_hot(size, &fetched).await?);
    assert_eq!(std::fs::read(fetched)?, b"[0,2097152]");
    Ok(())
}
