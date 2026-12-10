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
        shared: None,
        disks: Mutex::default(),
        building: Mutex::default(),
        downloading: Mutex::default(),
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

#[tokio::test]
async fn a_shared_disk_is_downloaded_instead_of_built() -> Result<()> {
    let root = tempfile::tempdir()?;
    let bucket = crate::bucket::FileBucket::new(root.path().join("bucket"))?;
    let image = squashfs(8192);
    bucket
        .compare_and_swap(
            "code-disks/key-1.4.2.squashfs",
            None,
            Payload::Memory(image.into()),
        )
        .await?;
    let disks = disks(root.path(), Arc::new(bucket));

    assert_eq!(disks.download("key").await, Some(true));

    assert!(disks.building.lock().unwrap().is_empty());
    assert!(disks.disks.lock().unwrap().contains_key("key"));
    let kept = std::fs::metadata(disks.path("key"))?;
    assert_eq!(kept.len(), CAPACITY_BYTES);
    assert_eq!(kept.permissions().mode() & 0o777, 0o444);
    Ok(())
}

#[tokio::test]
async fn a_built_disk_is_shared_without_its_padding() -> Result<()> {
    let root = tempfile::tempdir()?;
    let bucket = Arc::new(crate::bucket::FileBucket::new(root.path().join("bucket"))?);
    let disks = disks(root.path(), bucket.clone());
    let image = root.path().join("built.img");
    std::fs::write(&image, squashfs(8192))?;
    pad(&image).await?;

    disks.keep("key", &image).await?;
    disks.share("key", 8192);

    let shared = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(object) = bucket.get("code-disks/key-1.4.2.squashfs").await? {
                return anyhow::Ok(object.bytes);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    assert_eq!(shared.len(), 8192);
    assert!(disks.disks.lock().unwrap().contains_key("key"));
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

fn disks(root: &Path, bucket: Arc<dyn Bucket>) -> Arc<CodeDisks> {
    let disks = root.join("disks");
    std::fs::create_dir(&disks).unwrap();
    Arc::new(CodeDisks {
        root: disks,
        bun: "bun".into(),
        storage: OnceCell::new(),
        shared: Some(SharedDisks {
            bucket,
            bun_version: "1.4.2".into(),
        }),
        disks: Mutex::default(),
        building: Mutex::default(),
        downloading: Mutex::default(),
        builds: Semaphore::new(1),
        memory: Budget::new(BUILD_MEMORY_MIB),
    })
}

fn squashfs(len: usize) -> Vec<u8> {
    let mut image = vec![0; len];
    image[..4].copy_from_slice(SQUASHFS_MAGIC);
    image[40..48].copy_from_slice(&(len as u64 - 100).to_le_bytes());
    image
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

    const BUILDER: &str = r#"
    import { mkdir, symlink, writeFile } from "node:fs/promises";
    import path from "node:path";
    const [sdk, root] = process.argv.slice(1);
    const { buildActor } = await import(path.join(sdk, "dist/compiler/actor-build.js"));
    const dependency = path.join(root, "node_modules/commonjs-dependency");
    await mkdir(dependency, { recursive: true });
    await mkdir(path.join(root, "src"));
    await symlink(sdk, path.join(root, "node_modules/durable-actors"), "dir");
    await writeFile(path.join(root, "package.json"), JSON.stringify({ type: "module" }));
    await writeFile(path.join(root, "tsconfig.json"), JSON.stringify({ compilerOptions: {
        target: "ES2022", module: "NodeNext", strict: true, skipLibCheck: true,
        typeRoots: [path.join(sdk, "node_modules/@types")] } }));
    await writeFile(path.join(dependency, "package.json"), JSON.stringify({ main: "index.js", types: "index.d.ts" }));
    await writeFile(path.join(dependency, "index.d.ts"), "declare const dependency: Record<string, string>\nexport = dependency\n");
    await writeFile(path.join(dependency, "index.js"),
        'module.exports = { events: typeof require("node:events").EventEmitter, dirname: __dirname }');
    await writeFile(path.join(root, "src/actors.ts"), `import { Actor } from "durable-actors";
        import dependency from "commonjs-dependency";
        export class Counter extends Actor {
            static readonly dependency = dependency;
            async read(): Promise<number> { return 7 }
        }`);
    await buildActor(path.join(root, "src/actors.ts"), path.join(root, "files/actors.mjs"));
    "#;

    const LOADER: &str = r#"
    const [sdk, entry] = process.argv.slice(1);
    const { loadActorEntrypoint } = await import(`${sdk}/dist/host/actor-entrypoint.js`);
    const artifact = await import(entry);
    console.log(JSON.stringify({
        exports: Object.keys(artifact).sort(),
        actors: await loadActorEntrypoint(entry),
        dependency: artifact.actors.Counter.dependency,
    }));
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
    #[ignore = "needs the built SDK, which CI builds after the unit tests"]
    async fn an_actor_from_the_sdk_compiler_loads_from_bytecode() -> Result<()> {
        let bun = bun().context("bun is not installed")?;
        let sdk = Path::new(env!("CARGO_MANIFEST_DIR")).join("sdk");
        let root = tempfile::tempdir()?;
        let files = root.path().join("files");
        let built = std::process::Command::new(&bun)
            .args(["-e", BUILDER])
            .args([&sdk, root.path()])
            .output()?;
        assert!(
            built.status.success(),
            "{}",
            String::from_utf8_lossy(&built.stderr)
        );

        assert!(compile(&bun, &files, &bundle()).await);

        assert!(files.join(BYTECODE).exists());
        let loaded = std::process::Command::new(&bun)
            .env("BUN_JSC_verboseDiskCache", "1")
            .args(["-e", LOADER])
            .args([sdk, files.join(ENTRY)])
            .output()?;
        let stderr = String::from_utf8_lossy(&loaded.stderr);
        assert!(loaded.status.success(), "{stderr}");
        assert!(stderr.contains("Cache hit for sourceCode"), "{stderr}");
        let loaded: serde_json::Value = serde_json::from_slice(&loaded.stdout)?;
        assert_eq!(
            loaded,
            serde_json::json!({
                "exports": ["actors", "schemas", "version"],
                "actors": ["Counter"],
                "dependency": { "events": "function", "dirname": files },
            })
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
