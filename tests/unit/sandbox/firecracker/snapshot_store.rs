use super::*;
use crate::bucket::FileBucket;
use std::os::unix::fs::FileExt;

const SIZE: VmSize = VmSize {
    vcpus: 1,
    memory_mib: 256,
};

fn snapshot(directory: &Path) -> Result<()> {
    std::fs::create_dir_all(directory)?;
    std::fs::write(directory.join("vmstate"), b"device state")?;
    let memory = std::fs::File::create(directory.join("memory"))?;
    memory.set_len(8 << 20)?;
    memory.write_all_at(b"guest pages", 4 << 20)?;
    std::fs::write(directory.join(code_disk::NAME), b"squashfs")?;
    Ok(())
}

fn store(directory: &Path) -> Result<SnapshotStore> {
    let bucket = Arc::new(FileBucket::new(directory.join("bucket"))?);
    Ok(SnapshotStore::new(bucket, "runtime".into()))
}

#[tokio::test]
async fn a_snapshot_comes_back_with_the_same_bytes() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let store = store(directory.path())?;
    snapshot(&directory.path().join("built"))?;

    store
        .upload(SIZE, "key", &directory.path().join("built"))
        .await?;
    let into = directory.path().join("downloaded");
    std::fs::create_dir(&into)?;
    let bytes = store.download(SIZE, "key", &into).await?;
    assert!(bytes.is_some_and(|bytes| bytes > 0));

    for name in FILES {
        let built = std::fs::read(directory.path().join("built").join(name))?;
        assert_eq!(std::fs::read(into.join(name))?, built, "{name}");
    }
    Ok(())
}

#[tokio::test]
async fn an_unsnapshottable_deployment_is_known_and_has_nothing_to_download() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let store = store(directory.path())?;

    store.mark_unsnapshottable(SIZE, "key").await?;

    assert!(store.has(SIZE, "key").await?);
    assert_eq!(store.download(SIZE, "key", directory.path()).await?, None);
    Ok(())
}
