use std::{
    collections::HashMap,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use futures_util::future::{BoxFuture, FutureExt, Shared};
use google_cloud_storage::client::Storage;
use tokio::{
    process::Command,
    sync::{OnceCell, Semaphore},
};

use super::{config::SandboxdConfig, jail::Jail, vms::Budget};
use crate::{
    bucket::Bucket,
    bundle::{ActorBundle, MARKER},
    payload::Payload,
};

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
/// A start waits this long for a shared disk; one still downloading serves the next VM.
const DOWNLOAD_WAIT: Duration = Duration::from_secs(1);
const SQUASHFS_MAGIC: &[u8; 4] = b"hsqs";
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
type Download = Shared<BoxFuture<'static, bool>>;

/// Each deployment's code as a read-only disk. A node downloads the disk another node shared, or
/// builds and shares it the first time one of its VMs starts there. Disks last as long as their
/// sandboxd, whose Bun is the guest's.
pub(super) struct CodeDisks {
    root: PathBuf,
    bun: PathBuf,
    storage: OnceCell<Storage>,
    shared: Option<SharedDisks>,
    disks: Mutex<Disks>,
    building: Mutex<HashMap<String, Option<Instant>>>,
    downloading: Mutex<HashMap<String, Download>>,
    builds: Semaphore,
    memory: Arc<Budget>,
}

/// Bytecode only loads in the Bun that compiled it, so a shared disk is keyed by Bun's version too.
pub(super) struct SharedDisks {
    pub bucket: Arc<dyn Bucket>,
    pub bun_version: String,
}

impl SharedDisks {
    fn object(&self, key: &str) -> String {
        format!("code-disks/{key}-{}.squashfs", self.bun_version)
    }
}

struct Kept {
    used: Instant,
    bytes: u64,
}

pub(super) fn empty(config: &SandboxdConfig) -> PathBuf {
    config.local_images().join(NAME)
}

impl CodeDisks {
    pub fn new(
        config: &SandboxdConfig,
        memory: Arc<Budget>,
        bucket: Option<Arc<dyn Bucket>>,
    ) -> Arc<Self> {
        let shared = bucket
            .zip(config.images.bun_version.clone())
            .map(|(bucket, bun_version)| SharedDisks {
                bucket,
                bun_version,
            });
        Arc::new(Self {
            root: config.code_disks(),
            bun: config.images.bun.clone(),
            storage: OnceCell::new(),
            shared,
            disks: Mutex::default(),
            building: Mutex::default(),
            downloading: Mutex::default(),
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
        write(files.path(), &empty(config)).await?;
        Ok(())
    }

    /// Links the deployment's disk once this node has it, downloading a shared one first; until
    /// then the empty one, while the disk builds for the next VM. Returns whether the code is on
    /// the disk.
    pub async fn link_into(
        self: &Arc<Self>,
        config: &SandboxdConfig,
        jail: &Jail,
        bundle: Option<&ActorBundle>,
    ) -> Result<bool> {
        if let Some(bundle) = bundle {
            let key = bundle.key();
            if self.link_kept(jail, &key)?
                || self.obtain(bundle, &key).await && self.link_kept(jail, &key)?
            {
                return Ok(true);
            }
        }
        jail.link(&empty(config), NAME)?;
        Ok(false)
    }

    /// Linked under the lock: eviction deletes a disk only after removing its entry.
    fn link_kept(&self, jail: &Jail, key: &str) -> Result<bool> {
        let mut disks = self.disks.lock().unwrap();
        let Some(kept) = disks.get_mut(key) else {
            return Ok(false);
        };
        kept.used = Instant::now();
        jail.link(&self.path(key), NAME)?;
        Ok(true)
    }

    /// Whether the disk is now kept here. A disk not shared, or not downloaded, builds in the
    /// background for a later VM.
    async fn obtain(self: &Arc<Self>, bundle: &ActorBundle, key: &str) -> bool {
        if self.shared.is_none() || self.building.lock().unwrap().contains_key(key) {
            self.build_in_background(bundle.clone(), key.to_owned());
            return false;
        }
        let download = self
            .downloading
            .lock()
            .unwrap()
            .entry(key.to_owned())
            .or_insert_with(|| self.start_download(bundle.clone(), key.to_owned()))
            .clone();
        tokio::time::timeout(DOWNLOAD_WAIT, download)
            .await
            .unwrap_or(false)
    }

    fn start_download(self: &Arc<Self>, bundle: ActorBundle, key: String) -> Download {
        let disks = self.clone();
        tokio::spawn(async move {
            let started = Instant::now();
            let downloaded = match disks.fetch(&key).await {
                Ok(Some(bytes)) => {
                    tracing::info!(
                        event = "firecracker_code_disk_downloaded",
                        bytes,
                        duration_ms = started.elapsed().as_secs_f64() * 1000.0
                    );
                    true
                }
                Ok(None) => false,
                Err(error) => {
                    tracing::warn!(event = "firecracker_code_disk_download_failed",
                        error = %format!("{error:#}"), "shared code disk not downloaded");
                    false
                }
            };
            if !downloaded {
                disks.build_in_background(bundle, key.clone());
            }
            disks.downloading.lock().unwrap().remove(&key);
            downloaded
        })
        .map(|downloaded| downloaded.unwrap_or(false))
        .boxed()
        .shared()
    }

    async fn fetch(&self, key: &str) -> Result<Option<u64>> {
        let shared = self.shared.as_ref().context("no shared disks")?;
        let staging = tempfile::tempdir_in(&self.root)?;
        let image = staging.path().join(NAME);
        let Some(bytes) = shared
            .bucket
            .download_to(&shared.object(key), &image)
            .await?
        else {
            return Ok(None);
        };
        verify(&image, bytes).await?;
        pad(&image).await?;
        self.keep(key, &image).await?;
        Ok(Some(bytes))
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
        let packed = write(&files, &image).await?;
        self.keep(key, &image).await?;
        self.share(key, packed);
        Ok(bytecode)
    }

    async fn keep(&self, key: &str, image: &Path) -> Result<()> {
        let path = self.path(key);
        tokio::fs::rename(image, &path).await?;
        let kept = Kept {
            used: Instant::now(),
            bytes: std::os::unix::fs::MetadataExt::blocks(&std::fs::metadata(&path)?) * 512,
        };
        self.disks.lock().unwrap().insert(key.to_owned(), kept);
        Ok(())
    }

    /// Uploads the disk without its padding. The first upload wins, and an object appears whole
    /// or not at all.
    fn share(&self, key: &str, packed: u64) {
        let Some(shared) = &self.shared else {
            return;
        };
        let (bucket, object, path) = (shared.bucket.clone(), shared.object(key), self.path(key));
        tokio::spawn(async move {
            let uploaded = async {
                let file = std::fs::File::open(&path)?;
                let payload = Payload::from_file(Arc::new(file), usize::try_from(packed)?);
                bucket.compare_and_swap(&object, None, payload).await
            }
            .await;
            match uploaded {
                Ok(created) => tracing::info!(
                    event = "firecracker_code_disk_shared",
                    bytes = packed,
                    created
                ),
                Err(error) => tracing::warn!(event = "firecracker_code_disk_share_failed",
                    error = %format!("{error:#}"), "code disk not shared"),
            }
        });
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

/// Returns the packed size, before padding.
async fn write(files: &Path, image: &Path) -> Result<u64> {
    tokio::fs::set_permissions(files, PermissionsExt::from_mode(0o755)).await?;
    let pending = image.with_extension("pending");
    pack(files, &pending).await?;
    let packed = tokio::fs::metadata(&pending).await?.len();
    pad(&pending).await?;
    tokio::fs::rename(pending, image).await?;
    Ok(packed)
}

/// A downloaded disk holds a whole filesystem: its superblock's size fits in what arrived.
async fn verify(image: &Path, bytes: u64) -> Result<()> {
    use tokio::io::AsyncReadExt;
    let mut superblock = [0; 48];
    tokio::fs::File::open(image)
        .await?
        .read_exact(&mut superblock)
        .await?;
    let used = u64::from_le_bytes(superblock[40..48].try_into()?);
    ensure!(
        &superblock[..4] == SQUASHFS_MAGIC && used <= bytes,
        "shared code disk is incomplete"
    );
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
