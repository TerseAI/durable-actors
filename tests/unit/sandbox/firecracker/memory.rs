use super::*;

const PAGE: usize = 4096;

#[tokio::test]
async fn zero_pages_become_holes() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let memory = directory.path().join("memory");
    let mut pages = vec![0; 64 * PAGE];
    pages[40 * PAGE..41 * PAGE].fill(0xAA);
    std::fs::write(&memory, &pages)?;

    drop_zero_pages(memory.clone()).await?;

    assert_eq!(std::fs::read(&memory)?, pages);
    // Other filesystems place holes on coarser boundaries.
    #[cfg(target_os = "linux")]
    assert_eq!(
        std::os::unix::fs::MetadataExt::blocks(&std::fs::metadata(&memory)?) * 512,
        PAGE as u64
    );
    Ok(())
}

#[tokio::test]
async fn links_left_in_place_of_the_files_are_not_followed() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let memory = directory.path().join("memory");
    let other = directory.path().join("other");
    std::fs::write(&memory, [0xAA; PAGE])?;
    std::fs::write(&other, "kept")?;
    std::os::unix::fs::symlink(&other, memory.with_extension("sparse"))?;

    drop_zero_pages(memory.clone()).await?;

    assert_eq!(std::fs::read(&memory)?, [0xAA; PAGE]);
    assert_eq!(std::fs::read(&other)?, b"kept");

    std::fs::remove_file(&memory)?;
    std::os::unix::fs::symlink(&other, &memory)?;
    assert!(drop_zero_pages(memory).await.is_err());
    Ok(())
}
