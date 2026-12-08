use super::*;

#[tokio::test]
async fn files_are_staged_at_their_paths_in_the_bundle() -> Result<()> {
    let root = tempfile::tempdir()?;
    let files = HashMap::from([
        ("actors.mjs".to_owned(), b"code".to_vec()),
        ("chunks/a.mjs".to_owned(), b"chunk".to_vec()),
    ]);

    write_files(root.path(), &files).await?;

    assert_eq!(std::fs::read(root.path().join("actors.mjs"))?, b"code");
    assert_eq!(std::fs::read(root.path().join("chunks/a.mjs"))?, b"chunk");
    Ok(())
}

#[tokio::test]
async fn staged_code_is_readable_by_an_executor_of_another_user() -> Result<()> {
    let staged = tempfile::tempdir()?;
    let root = staged.path();
    let files = HashMap::from([("chunks/a.mjs".to_owned(), b"chunk".to_vec())]);

    write_files(root, &files).await?;

    let mode =
        |path: &Path| -> Result<u32> { Ok(std::fs::metadata(path)?.permissions().mode() & 0o777) };
    assert_eq!(mode(&root.join("chunks/a.mjs"))?, 0o644);
    assert_eq!(mode(&root.join("chunks"))?, 0o755);
    assert_eq!(mode(root)?, 0o755);
    Ok(())
}

#[tokio::test]
async fn a_file_cannot_be_staged_outside_the_image() -> Result<()> {
    let root = tempfile::tempdir()?;
    let files = HashMap::from([("../escaped.mjs".to_owned(), b"code".to_vec())]);
    assert!(write_files(root.path(), &files).await.is_err());
    Ok(())
}

#[tokio::test]
async fn every_image_has_the_same_size_and_is_read_only() -> Result<()> {
    let root = tempfile::tempdir()?;
    let image = root.path().join(NAME);
    std::fs::write(&image, b"squashfs")?;

    pad(&image).await?;

    let metadata = std::fs::metadata(&image)?;
    assert_eq!(metadata.len(), CAPACITY_BYTES);
    assert_eq!(metadata.permissions().mode() & 0o777, 0o444);
    Ok(())
}

#[tokio::test]
async fn code_larger_than_the_disk_is_refused() -> Result<()> {
    let root = tempfile::tempdir()?;
    let image = root.path().join(NAME);
    std::fs::File::create(&image)?.set_len(CAPACITY_BYTES + 1)?;
    assert!(pad(&image).await.is_err());
    Ok(())
}
