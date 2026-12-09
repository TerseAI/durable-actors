use super::*;

#[tokio::test]
async fn every_image_has_one_size_and_is_read_only() -> Result<()> {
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
