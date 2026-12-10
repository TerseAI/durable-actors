use super::*;
use crate::bundle::BundleFile;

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

#[tokio::test]
async fn code_compiles_to_bytecode_behind_its_entrypoint() -> Result<()> {
    let Some(bun) = bun() else { return Ok(()) };
    let root = tempfile::tempdir()?;
    let files = code(root.path(), "export const version = 1;\n")?;

    assert!(compile(&bun, &files, &bundle()).await);

    assert!(files.join("actors.js.jsc").exists());
    assert_eq!(
        std::fs::read_to_string(files.join(ENTRY))?,
        "export * from \"./actors.js\";\n"
    );
    Ok(())
}

#[tokio::test]
async fn code_that_cannot_be_commonjs_stays_esm() -> Result<()> {
    let Some(bun) = bun() else { return Ok(()) };
    let root = tempfile::tempdir()?;
    let source = "export const version = await Promise.resolve(1);\n";
    let files = code(root.path(), source)?;

    assert!(!compile(&bun, &files, &bundle()).await);

    assert_eq!(std::fs::read_to_string(files.join(ENTRY))?, source);
    assert!(!files.join(COMPILED).exists());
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

fn bun() -> Option<PathBuf> {
    std::process::Command::new("bun")
        .arg("--version")
        .output()
        .is_ok_and(|output| output.status.success())
        .then(|| "bun".into())
}

fn code(root: &Path, source: &str) -> Result<PathBuf> {
    let files = root.join("files");
    std::fs::create_dir(&files)?;
    std::fs::write(files.join(ENTRY), source)?;
    Ok(files)
}

fn bundle() -> ActorBundle {
    ActorBundle {
        bucket: "code".into(),
        files: vec![BundleFile {
            path: ENTRY.into(),
            object: "actors.mjs".into(),
            generation: 1,
            sha256: String::new(),
        }],
    }
}
