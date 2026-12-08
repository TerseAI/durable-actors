use super::*;

#[tokio::test]
async fn stocks_sparse_copies_of_the_empty_scratch_image() -> Result<()> {
    use std::os::unix::fs::MetadataExt;
    let directory = tempfile::tempdir()?;
    let image = directory.path().join(SCRATCH_IMAGE);
    format_scratch(&image, 10240).await?;
    let stock = EmptyDisks::new(image, directory.path().join("stock"), "scratch", 2);

    stock.clone().restock().await;
    let first = stock.take().await?;
    let second = stock.take().await?;

    assert_ne!(first, second);
    for disk in [&first, &second] {
        let disk = std::fs::metadata(disk)?;
        assert_eq!(disk.len(), 10 << 30);
        assert!(
            disk.blocks() * 512 < 64 << 20,
            "{} bytes held",
            disk.blocks() * 512
        );
    }
    assert!(
        first
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("scratch-")
    );
    Ok(())
}
