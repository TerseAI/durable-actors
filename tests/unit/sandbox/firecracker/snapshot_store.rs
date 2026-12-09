use super::*;
use crate::bucket::FileBucket;

const SIZE: VmSize = VmSize {
    vcpus: 1,
    memory_mib: 256,
};

fn snapshot(directory: &Path) -> Result<()> {
    std::fs::create_dir_all(directory)?;
    std::fs::write(directory.join("vmstate"), b"device state")?;
    let memory = File::create(directory.join("memory"))?;
    memory.set_len(8 << 20)?;
    memory.write_all_at(b"guest pages", 4 << 20)?;
    std::fs::write(directory.join(code_disk::NAME), b"squashfs")?;
    Ok(())
}

fn store(bucket: &Path) -> Result<SnapshotStore> {
    let bucket = Arc::new(FileBucket::new(bucket.into())?);
    Ok(SnapshotStore::new(bucket, "runtime".into()))
}

use std::os::unix::fs::FileExt;

#[tokio::test]
async fn a_snapshot_comes_back_with_the_same_bytes_and_its_holes() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let store = store(&directory.path().join("bucket"))?;
    snapshot(&directory.path().join("built"))?;

    store
        .upload(SIZE, "key", &directory.path().join("built"))
        .await?;
    let into = directory.path().join("downloaded");
    std::fs::create_dir(&into)?;
    assert!(store.download(SIZE, "key", &into).await?);

    for name in FILES {
        let built = std::fs::read(directory.path().join("built").join(name))?;
        assert_eq!(std::fs::read(into.join(name))?, built, "{name}");
    }
    // APFS allocates these small files whole.
    #[cfg(target_os = "linux")]
    {
        let memory = std::fs::metadata(into.join("memory"))?;
        assert!(std::os::unix::fs::MetadataExt::blocks(&memory) * 512 <= 2 << 20);
    }
    Ok(())
}

#[tokio::test]
async fn a_downloaded_file_that_does_not_match_its_manifest_is_refused() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let bucket = Arc::new(FileBucket::new(directory.path().join("bucket"))?);
    let store = SnapshotStore::new(bucket.clone(), "runtime".into());
    snapshot(&directory.path().join("built"))?;
    store
        .upload(SIZE, "key", &directory.path().join("built"))
        .await?;
    let vmstate = bucket
        .list("runtime/")
        .await?
        .into_iter()
        .find(|object| object.ends_with("vmstate.zst"))
        .unwrap();
    let generation = bucket.get(&vmstate).await?.unwrap().generation;
    let other = zstd::encode_all(&b"other state"[..], 3)?;
    assert!(
        bucket
            .compare_and_swap(&vmstate, Some(generation), other.into())
            .await?
    );

    let into = directory.path().join("downloaded");
    std::fs::create_dir(&into)?;
    assert!(store.download(SIZE, "key", &into).await.is_err());
    Ok(())
}

#[tokio::test]
async fn snapshots_no_deployment_wants_are_deleted() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let bucket = Arc::new(FileBucket::new(directory.path().join("bucket"))?);
    let store = SnapshotStore::new(bucket.clone(), "runtime".into());
    snapshot(&directory.path().join("built"))?;
    for key in ["kept", "gone"] {
        store
            .upload(SIZE, key, &directory.path().join("built"))
            .await?;
    }
    store.mark_unsnapshottable(SIZE, "unsnapshottable").await?;

    let wanted = HashSet::from([
        store.prefix(SIZE, "kept"),
        store.prefix(SIZE, "unsnapshottable"),
        store.prefix(SIZE, "missing"),
    ]);
    let present = store.retain(&wanted).await?;

    assert_eq!(
        present,
        HashSet::from([
            store.prefix(SIZE, "kept"),
            store.prefix(SIZE, "unsnapshottable")
        ])
    );
    assert!(bucket.list(&store.prefix(SIZE, "gone")).await?.is_empty());
    Ok(())
}
