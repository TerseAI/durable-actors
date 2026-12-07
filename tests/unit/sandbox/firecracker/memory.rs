use std::os::unix::fs::FileExt;

use super::*;

const PAGE: usize = 4096;

#[tokio::test]
async fn changed_pages_are_laid_over_the_memory_file() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let (memory, changes) = (
        directory.path().join("memory"),
        directory.path().join("changes"),
    );
    std::fs::write(&memory, vec![0xAA; 64 * PAGE])?;
    let sparse = File::create(&changes)?;
    sparse.set_len(64 * PAGE as u64)?;
    sparse.write_all_at(&[0xBB; PAGE], 40 * PAGE as u64)?;

    let changed = apply(changes, memory.clone()).await?;

    assert_eq!(changed, PAGE as u64);
    let memory = std::fs::read(&memory)?;
    assert!(memory[..40 * PAGE].iter().all(|byte| *byte == 0xAA));
    assert!(
        memory[40 * PAGE..41 * PAGE]
            .iter()
            .all(|byte| *byte == 0xBB)
    );
    assert!(memory[41 * PAGE..].iter().all(|byte| *byte == 0xAA));
    Ok(())
}

#[tokio::test]
async fn zero_pages_become_holes_that_a_copy_keeps() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let (memory, copied) = (
        directory.path().join("memory"),
        directory.path().join("copy"),
    );
    let mut pages = vec![0; 64 * PAGE];
    pages[40 * PAGE..41 * PAGE].fill(0xAA);
    std::fs::write(&memory, &pages)?;

    drop_zero_pages(memory.clone()).await?;
    copy(memory.clone(), copied.clone()).await?;

    for file in [&memory, &copied] {
        assert_eq!(std::fs::read(file)?, pages);
        // Other filesystems place holes on coarser boundaries.
        #[cfg(target_os = "linux")]
        assert_eq!(
            std::os::unix::fs::MetadataExt::blocks(&std::fs::metadata(file)?) * 512,
            PAGE as u64
        );
    }
    Ok(())
}
