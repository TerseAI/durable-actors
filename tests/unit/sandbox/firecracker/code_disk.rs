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
async fn builds_wait_for_a_permit_and_give_way_when_memory_is_short() -> Result<()> {
    let root = tempfile::tempdir()?;
    let disks = Arc::new(CodeDisks {
        root: root.path().to_owned(),
        bun: "bun".into(),
        storage: OnceCell::new(),
        disks: Mutex::default(),
        building: Mutex::default(),
        builds: Semaphore::new(1),
        memory: Budget::new(BUILD_MEMORY_MIB - 1),
    });
    let permit = disks.builds.acquire().await?;

    disks.build_in_background(bundle(), "key".into());
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(disks.building.lock().unwrap().get("key"), Some(&None));

    drop(permit);
    tokio::time::timeout(Duration::from_secs(5), async {
        while disks.building.lock().unwrap().contains_key("key") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert_eq!(disks.memory.used(), 0);
    assert!(disks.disks.lock().unwrap().is_empty());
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

#[cfg(target_os = "linux")]
mod compiling {
    use super::*;

    const ACTOR: &str = r#"import { Actor } from "durable-actors";
    class Counter extends Actor {
        count = 0;
        async increment() { return ++this.count; }
    }
    export const actors = { Counter };
    export const version = 1;
    export const schemas = [{ actorName: "Counter", fields: [] }];
    "#;

    const LOADER: &str = r#"const [sdk, entry] = process.argv.slice(1);
    const { loadActorEntrypoint } = await import(`${sdk}/host/actor-entrypoint.ts`);
    const exports = Object.keys(await import(entry)).sort();
    console.log(JSON.stringify({ exports, actors: await loadActorEntrypoint(entry) }));
    "#;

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

    #[tokio::test]
    async fn compiling_reads_no_host_file_and_runs_no_macro() -> Result<()> {
        let Some(bun) = bun() else { return Ok(()) };
        let root = tempfile::tempdir()?;
        let secret = root.path().join("secret.txt");
        std::fs::write(&secret, "host-secret-5f3a")?;
        let ran = root.path().join("ran");
        let macro_source = format!(
            "import {{ writeFileSync }} from \"node:fs\";\nexport function mark() {{ writeFileSync({ran:?}, \"x\"); return 1; }}\n"
        );
        for (name, source) in [
            (
                "absolute",
                format!("import secret from {secret:?} with {{ type: \"text\" }};\nexport {{ secret }};\n"),
            ),
            (
                "macro",
                "import { mark } from \"./mark.ts\" with { type: \"macro\" };\nexport const marked = mark();\n".to_owned(),
            ),
        ] {
            let files = code(&root.path().join(name), &source)?;
            std::fs::write(files.join("mark.ts"), &macro_source)?;

            compile(&bun, &files, &bundle()).await;

            for file in std::fs::read_dir(&files)? {
                assert!(!std::fs::read(file?.path())?.windows(16).any(|bytes| bytes == b"host-secret-5f3a"));
            }
        }
        assert!(!ran.exists());
        Ok(())
    }

    #[tokio::test]
    #[ignore = "needs the SDK's dependencies, installed after the unit tests in CI"]
    async fn a_compiled_actor_loads_with_its_exports_and_the_sdk() -> Result<()> {
        let bun = bun().context("bun is not installed")?;
        let sdk = Path::new(env!("CARGO_MANIFEST_DIR")).join("sdk/src");
        let root = tempfile::tempdir()?;
        let package = root.path().join("node_modules/durable-actors");
        std::fs::create_dir_all(&package)?;
        std::fs::write(
            package.join("package.json"),
            r#"{"type":"module","main":"index.js"}"#,
        )?;
        let index = format!("export * from {:?};\n", sdk.join("index.ts"));
        std::fs::write(package.join("index.js"), index)?;
        let files = code(root.path(), ACTOR)?;

        assert!(compile(&bun, &files, &bundle()).await);

        let loaded = std::process::Command::new(&bun)
            .args(["-e", LOADER])
            .args([sdk, files.join(ENTRY)])
            .output()?;
        let stdout = String::from_utf8_lossy(&loaded.stdout);
        assert!(
            loaded.status.success(),
            "{}",
            String::from_utf8_lossy(&loaded.stderr)
        );
        assert_eq!(
            stdout.trim(),
            r#"{"exports":["actors","schemas","version"],"actors":["Counter"]}"#
        );
        Ok(())
    }

    fn bun() -> Option<PathBuf> {
        let output = std::process::Command::new("bun")
            .args(["-e", "console.log(process.execPath)"])
            .output()
            .ok()?;
        output
            .status
            .success()
            .then(|| String::from_utf8_lossy(&output.stdout).trim().into())
    }

    fn code(root: &Path, source: &str) -> Result<PathBuf> {
        let files = root.join("files");
        std::fs::create_dir_all(&files)?;
        std::fs::write(files.join(ENTRY), source)?;
        Ok(files)
    }
}
