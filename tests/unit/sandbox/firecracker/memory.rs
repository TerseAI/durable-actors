use std::os::unix::fs::MetadataExt;

use super::*;

const PAGE: usize = 4096;

/// A jail a VM's user writes and the directory the agent keeps its snapshot in.
fn directories() -> Result<(tempfile::TempDir, PathBuf, PathBuf)> {
    let directory = tempfile::tempdir()?;
    let (jail, kept) = (directory.path().join("jail"), directory.path().join("kept"));
    std::fs::create_dir(&jail)?;
    std::fs::create_dir(&kept)?;
    Ok((directory, jail, kept))
}

#[tokio::test]
async fn the_copy_is_read_only_and_zero_pages_become_holes() -> Result<()> {
    let (_directory, jail, kept) = directories()?;
    let (written, copy) = (jail.join("memory"), kept.join("memory"));
    let mut pages = vec![0; 64 * PAGE];
    pages[40 * PAGE..41 * PAGE].fill(0xAA);
    std::fs::write(&written, &pages)?;
    std::fs::set_permissions(&written, PermissionsExt::from_mode(0o666))?;

    copy_sparse(written.clone(), copy.clone(), 0o444, pages.len() as u64).await?;

    assert_eq!(std::fs::read(&copy)?, pages);
    let (written, copy) = (std::fs::metadata(&written)?, std::fs::metadata(&copy)?);
    assert_eq!(copy.permissions().mode() & 0o777, 0o444);
    assert_ne!(copy.ino(), written.ino());
    // Other filesystems place holes on coarser boundaries.
    #[cfg(target_os = "linux")]
    assert_eq!(copy.blocks() * 512, PAGE as u64);
    Ok(())
}

#[tokio::test]
async fn a_link_or_a_second_name_left_as_the_file_is_not_copied() -> Result<()> {
    let (directory, jail, kept) = directories()?;
    let (written, copy) = (jail.join("vmstate"), kept.join("vmstate"));
    let shared = directory.path().join("shared");
    std::fs::write(&shared, "shared")?;

    std::os::unix::fs::symlink(&shared, &written)?;
    assert!(
        copy_sparse(written.clone(), copy.clone(), 0o444, 1 << 20)
            .await
            .is_err()
    );
    std::fs::remove_file(&written)?;
    std::fs::hard_link(&shared, &written)?;
    assert!(
        copy_sparse(written, copy.clone(), 0o444, 1 << 20)
            .await
            .is_err()
    );

    assert!(!copy.exists());
    Ok(())
}

#[tokio::test]
async fn a_file_longer_than_the_vm_may_write_is_refused() -> Result<()> {
    let (_directory, jail, kept) = directories()?;
    let written = jail.join("memory");
    File::create(&written)?.set_len(1 << 40)?;

    let refused = copy_sparse(written, kept.join("memory"), 0o400, 1 << 20).await;

    assert!(refused.is_err());
    assert_eq!(std::fs::read_dir(kept)?.count(), 0);
    Ok(())
}
