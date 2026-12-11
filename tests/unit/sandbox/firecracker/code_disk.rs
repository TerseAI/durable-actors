use super::*;

#[tokio::test]
async fn every_disk_has_one_size_and_is_read_only() -> Result<()> {
    let root = tempfile::tempdir()?;
    let image = root.path().join(NAME);
    std::fs::write(&image, b"squashfs")?;

    pad(&image).await?;

    let metadata = std::fs::metadata(&image)?;
    assert_eq!(metadata.len(), CAPACITY_BYTES);
    assert_eq!(metadata.permissions().mode() & 0o777, 0o444);

    let larger = root.path().join("larger.img");
    std::fs::File::create(&larger)?.set_len(CAPACITY_BYTES + 1)?;
    assert!(pad(&larger).await.is_err());
    Ok(())
}

#[tokio::test]
async fn a_disk_cut_short_is_refused() -> Result<()> {
    let root = tempfile::tempdir()?;
    let image = root.path().join(NAME);
    std::fs::write(&image, squashfs(8192))?;

    assert!(verify(&image, 8192).await.is_ok());
    assert!(verify(&image, 4096).await.is_err());
    Ok(())
}

#[test]
fn disks_over_the_budget_or_unused_go_least_recently_used_first() {
    let (minute, hour) = (Duration::from_secs(60), Duration::from_secs(3600));
    let start = Instant::now();
    let kept = |name: &str, used, bytes| (name.to_owned(), Kept { used, bytes });
    let mut disks = Disks::from([
        kept("oldest", start, 30),
        kept("newest", start + 2 * minute, 30),
        kept("middle", start + minute, 30),
    ]);

    let evicted = evict(&mut disks, start + 3 * minute, hour, 50);

    assert_eq!(evicted, ["middle", "oldest"]);
    assert_eq!(evict(&mut disks, start + 3 * hour, hour, 50).len(), 1);
}

fn squashfs(len: usize) -> Vec<u8> {
    let mut image = vec![0; len];
    image[..4].copy_from_slice(SQUASHFS_MAGIC);
    image[40..48].copy_from_slice(&(len as u64 - 100).to_le_bytes());
    image
}
