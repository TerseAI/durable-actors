use std::{
    collections::HashMap,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Result, anyhow, ensure};
use futures_util::future::{BoxFuture, FutureExt, Shared};
use google_cloud_storage::client::Storage;
use tokio::sync::OnceCell;

use super::{config::SandboxdConfig, jail::Jail};
use crate::bundle::DeploymentDisk;

pub(super) const NAME: &str = "code.img";
/// A restored guest keeps the disk size its snapshot saw, so every image has this size.
const CAPACITY_BYTES: u64 = 8 << 30;
const UNUSED: Duration = Duration::from_secs(6 * 60 * 60);
const BUDGET_BYTES: u64 = 60 << 30;
const SQUASHFS_MAGIC: &[u8; 4] = b"hsqs";

pub(super) type Disks = HashMap<String, Kept>;
type Download = Shared<BoxFuture<'static, Result<(), Arc<anyhow::Error>>>>;

/// Each deployment's disk, built when it deployed and downloaded once per node. A VM whose
/// deployment has one starts once it is here; without one, the host installs the code.
pub(super) struct CodeDisks {
    root: PathBuf,
    storage: OnceCell<Storage>,
    disks: Mutex<Disks>,
    downloading: Mutex<HashMap<String, Download>>,
}

pub(super) struct Kept {
    pub used: Instant,
    bytes: u64,
}

pub(super) fn empty(config: &SandboxdConfig) -> PathBuf {
    config.local_images().join(NAME)
}

impl CodeDisks {
    pub fn new(config: &SandboxdConfig) -> Arc<Self> {
        Arc::new(Self {
            root: config.code_disks(),
            storage: OnceCell::new(),
            disks: Mutex::default(),
            downloading: Mutex::default(),
        })
    }

    pub async fn prepare(&self, config: &SandboxdConfig) -> Result<()> {
        if tokio::fs::try_exists(&self.root).await? {
            tokio::fs::remove_dir_all(&self.root).await?;
        }
        tokio::fs::create_dir_all(&self.root).await?;
        let file = tokio::fs::File::create(empty(config)).await?;
        file.set_len(CAPACITY_BYTES).await?;
        Ok(())
    }

    pub async fn obtain(self: &Arc<Self>, disk: &DeploymentDisk) -> Result<()> {
        if self.touch(&disk.sha256) {
            return Ok(());
        }
        let download = self
            .downloading
            .lock()
            .unwrap()
            .entry(disk.sha256.clone())
            .or_insert_with(|| self.start_download(disk.clone()))
            .clone();
        download.await.map_err(|error| anyhow!("{error:#}"))
    }

    /// Returns whether the code is on the disk.
    pub fn link_into(
        &self,
        config: &SandboxdConfig,
        jail: &Jail,
        disk: Option<&DeploymentDisk>,
    ) -> Result<bool> {
        let Some(disk) = disk else {
            jail.link(&empty(config), NAME)?;
            return Ok(false);
        };
        let disks = self.disks.lock().unwrap();
        ensure!(disks.contains_key(&disk.sha256), "code disk left this node");
        jail.link(&self.path(&disk.sha256), NAME)?;
        Ok(true)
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

    fn touch(&self, key: &str) -> bool {
        let mut disks = self.disks.lock().unwrap();
        disks
            .get_mut(key)
            .map(|kept| kept.used = Instant::now())
            .is_some()
    }

    fn start_download(self: &Arc<Self>, disk: DeploymentDisk) -> Download {
        let disks = self.clone();
        tokio::spawn(async move {
            let started = Instant::now();
            let fetched = disks.fetch(&disk).await;
            disks.downloading.lock().unwrap().remove(&disk.sha256);
            match &fetched {
                Ok(bytes) => tracing::info!(
                    event = "firecracker_code_disk_downloaded",
                    bytes,
                    duration_ms = started.elapsed().as_secs_f64() * 1000.0
                ),
                Err(error) => tracing::warn!(event = "firecracker_code_disk_download_failed",
                    error = %format!("{error:#}"), "code disk not downloaded"),
            }
            fetched.map(drop).map_err(Arc::new)
        })
        .map(|joined| joined.unwrap_or_else(|error| Err(Arc::new(error.into()))))
        .boxed()
        .shared()
    }

    async fn fetch(&self, disk: &DeploymentDisk) -> Result<u64> {
        let storage = self
            .storage
            .get_or_try_init(crate::bucket::gcs_storage)
            .await?;
        let staging = tempfile::tempdir_in(&self.root)?;
        let pending = staging.path().join(NAME);
        disk.download_to(&pending, storage).await?;
        let bytes = tokio::fs::metadata(&pending).await?.len();
        verify(&pending, bytes).await?;
        pad(&pending).await?;
        let path = self.path(&disk.sha256);
        tokio::fs::rename(&pending, &path).await?;
        let kept = Kept {
            used: Instant::now(),
            bytes: std::os::unix::fs::MetadataExt::blocks(&std::fs::metadata(&path)?) * 512,
        };
        self.disks.lock().unwrap().insert(disk.sha256.clone(), kept);
        Ok(bytes)
    }

    fn path(&self, key: &str) -> PathBuf {
        self.root.join(format!("{key}.img"))
    }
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
        "disk image is incomplete"
    );
    Ok(())
}

async fn pad(image: &Path) -> Result<()> {
    let file = tokio::fs::File::options().write(true).open(image).await?;
    ensure!(
        file.metadata().await?.len() <= CAPACITY_BYTES,
        "the deployment's disk is over {} GiB",
        CAPACITY_BYTES >> 30
    );
    file.set_len(CAPACITY_BYTES).await?;
    file.set_permissions(PermissionsExt::from_mode(0o444))
        .await?;
    Ok(())
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/code_disk.rs"]
mod tests;
