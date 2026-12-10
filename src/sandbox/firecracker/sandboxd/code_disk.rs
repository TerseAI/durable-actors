use std::{
    collections::HashMap,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use google_cloud_storage::client::Storage;
use tokio::{
    process::Command,
    sync::{OnceCell, Semaphore},
};

use super::{config::SandboxdConfig, jail::Jail, vms::Budget};
use crate::bundle::{ActorBundle, MARKER};

pub(super) const NAME: &str = "code.img";
/// A restored guest keeps the disk size its snapshot saw, so every image has this size.
const CAPACITY_BYTES: u64 = 1 << 30;
const GUEST_UID: &str = "10000";
const UNUSED: Duration = Duration::from_secs(6 * 60 * 60);
const BUDGET_BYTES: u64 = 20 << 30;
const RETRY_AFTER: Duration = Duration::from_secs(10 * 60);
const COMPILE_TIMEOUT: Duration = Duration::from_secs(120);
const BUILDS: usize = 2;
const BUILD_MEMORY_MIB: u64 = 1024;
const ENTRY: &str = "actors.mjs";
const COMPILED: &str = "actors.js";
const BYTECODE: &str = "actors.js.jsc";
/// Bun writes no bytecode for CommonJS that still reads `import.meta`, as SDK bundles do, and
/// inlines the build's `__dirname` and `__filename`.
const COMMONJS_GLOBALS: [(&str, &str); 3] = [
    ("require", "require"),
    ("dirname", "module.path"),
    ("filename", "module.filename"),
];

type Disks = HashMap<String, Kept>;

/// Each deployment's code as a read-only disk, built on the node the first time one of its VMs
/// starts there. Disks last as long as their sandboxd, whose Bun is the guest's.
pub(super) struct CodeDisks {
    root: PathBuf,
    bun: PathBuf,
    storage: OnceCell<Storage>,
    disks: Mutex<Disks>,
    building: Mutex<HashMap<String, Option<Instant>>>,
    builds: Semaphore,
    memory: Arc<Budget>,
}

struct Kept {
    used: Instant,
    bytes: u64,
}

pub(super) fn empty(config: &SandboxdConfig) -> PathBuf {
    config.local_images().join(NAME)
}

impl CodeDisks {
    pub fn new(config: &SandboxdConfig, memory: Arc<Budget>) -> Arc<Self> {
        Arc::new(Self {
            root: config.code_disks(),
            bun: config.images.bun.clone(),
            storage: OnceCell::new(),
            disks: Mutex::default(),
            building: Mutex::default(),
            builds: Semaphore::new(BUILDS),
            memory,
        })
    }

    pub async fn prepare(&self, config: &SandboxdConfig) -> Result<()> {
        if tokio::fs::try_exists(&self.root).await? {
            tokio::fs::remove_dir_all(&self.root).await?;
        }
        tokio::fs::create_dir_all(&self.root).await?;
        let files = tempfile::tempdir_in(&self.root)?;
        write(files.path(), &empty(config)).await
    }

    /// Links the deployment's disk once this node has it; until then the empty one, while the
    /// disk builds for the next VM. Returns whether the code is on the disk.
    pub fn link_into(
        self: &Arc<Self>,
        config: &SandboxdConfig,
        jail: &Jail,
        bundle: Option<&ActorBundle>,
    ) -> Result<bool> {
        if let Some(bundle) = bundle {
            let key = bundle.key();
            // Linked under the lock: eviction deletes a disk only after removing its entry.
            if let Some(kept) = self.disks.lock().unwrap().get_mut(&key) {
                kept.used = Instant::now();
                jail.link(&self.path(&key), NAME)?;
                return Ok(true);
            }
            self.build_in_background(bundle.clone(), key);
        }
        jail.link(&empty(config), NAME)?;
        Ok(false)
    }

    pub async fn collect(&self) {
        let evicted = evict(
            &mut self.disks.lock().unwrap(),
            Instant::now(),
            UNUSED,
            BUDGET_BYTES,
        );
        for key in evicted {
            let _ = tokio::fs::remove_file(self.path(&key)).await;
        }
    }

    fn build_in_background(self: &Arc<Self>, bundle: ActorBundle, key: String) {
        {
            let mut building = self.building.lock().unwrap();
            match building.get(&key) {
                Some(None) => return,
                Some(Some(failed)) if failed.elapsed() < RETRY_AFTER => return,
                _ => building.insert(key.clone(), None),
            };
        }
        let disks = self.clone();
        tokio::spawn(async move {
            let _permit = disks.builds.acquire().await;
            let Some(_memory) = disks.memory.take(BUILD_MEMORY_MIB) else {
                disks.building.lock().unwrap().remove(&key);
                return;
            };
            let started = Instant::now();
            let built = disks.build(&bundle, &key).await;
            let mut building = disks.building.lock().unwrap();
            match built {
                Ok(bytecode) => {
                    building.remove(&key);
                    tracing::info!(
                        event = "firecracker_code_disk_built",
                        bytecode,
                        duration_ms = started.elapsed().as_secs_f64() * 1000.0
                    );
                }
                Err(error) => {
                    building.insert(key, Some(Instant::now()));
                    tracing::warn!(event = "firecracker_code_disk_failed",
                        error = %format!("{error:#}"), "code disk not built");
                }
            }
        });
    }

    async fn build(&self, bundle: &ActorBundle, key: &str) -> Result<bool> {
        let staging = tempfile::tempdir_in(&self.root)?;
        let files = staging.path().join("files");
        tokio::fs::create_dir(&files).await?;
        let storage = self
            .storage
            .get_or_try_init(crate::bucket::gcs_storage)
            .await?;
        bundle.install(&files, storage, None).await?;
        let bytecode = compile(&self.bun, &files, bundle).await;
        tokio::fs::write(files.join(MARKER), bundle.key()).await?;
        let image = staging.path().join(NAME);
        write(&files, &image).await?;
        let path = self.path(key);
        tokio::fs::rename(&image, &path).await?;
        let kept = Kept {
            used: Instant::now(),
            bytes: std::os::unix::fs::MetadataExt::blocks(&std::fs::metadata(&path)?) * 512,
        };
        self.disks.lock().unwrap().insert(key.to_owned(), kept);
        Ok(bytecode)
    }

    fn path(&self, key: &str) -> PathBuf {
        self.root.join(format!("{key}.img"))
    }
}

/// Bytecode skips parsing on import. Bun only loads it for CommonJS, so code that cannot be
/// CommonJS, such as code with top-level `await`, stays ESM.
async fn compile(bun: &Path, files: &Path, bundle: &ActorBundle) -> bool {
    let compilable = bundle.entrypoint().is_ok_and(|entry| entry == ENTRY)
        && !bundle.files.iter().any(|file| file.path == COMPILED);
    if !compilable {
        return false;
    }
    match bytecode(bun, files).await {
        Ok(()) => true,
        Err(error) => {
            tracing::info!(event = "firecracker_code_bytecode_skipped",
                reason = %format!("{error:#}").chars().take(300).collect::<String>());
            false
        }
    }
}

async fn bytecode(bun: &Path, files: &Path) -> Result<()> {
    let out = tempfile::tempdir_in(files.parent().context("code files have a directory")?)?;
    let compiling = confined(bun, files, out.path())
        .args([
            "build",
            "/files/actors.mjs",
            "--outdir=/out",
            "--target=bun",
            "--format=cjs",
        ])
        .args([
            "--bytecode",
            "--minify-syntax",
            "--minify-whitespace",
            "--no-macros",
            "--external=*",
        ])
        .args(COMMONJS_GLOBALS.map(|(from, to)| format!("--define=import.meta.{from}={to}")))
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output();
    let compiled = tokio::time::timeout(COMPILE_TIMEOUT, compiling)
        .await
        .context("bun build timed out")??;
    ensure!(
        compiled.status.success(),
        "bun build failed: {}",
        String::from_utf8_lossy(&compiled.stderr).trim()
    );
    let outputs = [COMPILED, BYTECODE];
    for name in outputs {
        ensure!(
            tokio::fs::try_exists(out.path().join(name)).await?,
            "no_bytecode_output"
        );
    }
    for name in outputs {
        tokio::fs::rename(out.path().join(name), files.join(name)).await?;
    }
    tokio::fs::write(files.join(ENTRY), "export * from \"./actors.js\";\n").await?;
    Ok(())
}

/// Customer code is untrusted: the compiler sees only Bun, its libraries and the code, as nobody,
/// without the network or the node's processes.
fn confined(bun: &Path, files: &Path, out: &Path) -> Command {
    let mut command = Command::new("bwrap");
    command
        .args([
            "--unshare-all",
            "--unshare-user",
            "--uid",
            "65534",
            "--gid",
            "65534",
        ])
        .args([
            "--cap-drop",
            "ALL",
            "--die-with-parent",
            "--new-session",
            "--clearenv",
        ])
        .args([
            "--ro-bind",
            "/usr/lib",
            "/usr/lib",
            "--ro-bind-try",
            "/usr/lib64",
            "/usr/lib64",
        ])
        .args([
            "--symlink",
            "usr/lib",
            "/lib",
            "--symlink",
            "usr/lib64",
            "/lib64",
        ])
        .args(["--proc", "/proc", "--dev", "/dev"])
        .arg("--ro-bind")
        .args([bun, Path::new("/bun")])
        .arg("--ro-bind")
        .args([files, Path::new("/files")])
        .arg("--bind")
        .args([out, Path::new("/out")])
        .args(["--chdir", "/", "/bun"]);
    command
}

fn evict(disks: &mut Disks, now: Instant, unused: Duration, budget: u64) -> Vec<String> {
    let mut kept: Vec<_> = disks
        .iter()
        .map(|(key, kept)| (kept.used, kept.bytes, key.clone()))
        .collect();
    kept.sort_by_key(|(used, ..)| std::cmp::Reverse(*used));
    let mut kept_bytes = 0;
    let mut evicted = Vec::new();
    for (used, bytes, key) in kept {
        kept_bytes += bytes;
        if now.duration_since(used) > unused || kept_bytes > budget {
            disks.remove(&key);
            evicted.push(key);
        }
    }
    evicted
}

async fn write(files: &Path, image: &Path) -> Result<()> {
    tokio::fs::set_permissions(files, PermissionsExt::from_mode(0o755)).await?;
    let pending = image.with_extension("pending");
    pack(files, &pending).await?;
    pad(&pending).await?;
    tokio::fs::rename(pending, image).await?;
    Ok(())
}

/// Uncompressed, so imports pay for no decompression.
async fn pack(files: &Path, image: &Path) -> Result<()> {
    let packed = Command::new("mksquashfs")
        .arg(files)
        .arg(image)
        .args(["-noappend", "-no-progress", "-no-xattrs"])
        .args(["-noI", "-noD", "-noF"])
        .args(["-force-uid", GUEST_UID, "-force-gid", GUEST_UID])
        .stdin(Stdio::null())
        .output()
        .await
        .context("run mksquashfs")?;
    ensure!(
        packed.status.success(),
        "mksquashfs failed: {}",
        String::from_utf8_lossy(&packed.stderr).trim()
    );
    Ok(())
}

async fn pad(image: &Path) -> Result<()> {
    let file = tokio::fs::File::options().write(true).open(image).await?;
    ensure!(
        file.metadata().await?.len() <= CAPACITY_BYTES,
        "the code does not fit a code disk"
    );
    file.set_len(CAPACITY_BYTES).await?;
    file.set_permissions(PermissionsExt::from_mode(0o444))
        .await?;
    Ok(())
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/code_disk.rs"]
mod tests;
