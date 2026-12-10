//! Only sandboxd may read this bucket: snapshot memory holds secrets.

use std::{
    ffi::OsStr,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result, ensure};
use aws_lc_rs::digest::{Context as Digest, SHA256};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};

use super::{code_disk, config::SandboxdConfig};
use crate::{
    bucket::{Bucket, GcsBucket},
    bundle::ActorBundle,
    payload::{Payload, encode},
    sandbox::firecracker::{
        shared_snapshots::{MANIFEST, prefix},
        size::VmSize,
    },
};

const FILES: [&str; 3] = ["vmstate", "memory", code_disk::NAME];

pub(super) struct SnapshotStore {
    bucket: Arc<dyn Bucket>,
    runtime: String,
    code: Option<google_cloud_storage::client::Storage>,
}

/// No build means the deployment's code cannot be snapshotted.
#[derive(Serialize, Deserialize)]
struct Manifest {
    build: Option<String>,
}

impl SnapshotStore {
    pub async fn connect(bucket: &str, runtime: String) -> Result<Self> {
        let bucket = GcsBucket::new(bucket).await?;
        let code = Some(bucket.clients().storage);
        Ok(Self {
            bucket: Arc::new(bucket),
            runtime,
            code,
        })
    }

    #[cfg(test)]
    pub fn new(bucket: Arc<dyn Bucket>, runtime: String) -> Self {
        Self {
            bucket,
            runtime,
            code: None,
        }
    }

    pub fn runtime(&self) -> &str {
        &self.runtime
    }

    pub async fn install_code(&self, bundle: &ActorBundle, root: &Path) -> Result<()> {
        let storage = self.code.as_ref().context("no storage to read code from")?;
        bundle.install(root, storage, None).await?;
        Ok(())
    }

    pub async fn has(&self, size: VmSize, key: &str) -> Result<bool> {
        Ok(self.manifest(size, key).await?.is_some())
    }

    pub async fn upload(&self, size: VmSize, key: &str, directory: &Path) -> Result<()> {
        let snapshot = prefix(&self.runtime, size, key);
        let build = uuid::Uuid::new_v4().simple().to_string();
        for name in FILES {
            let compressed = directory.join(format!("{name}.zst"));
            zstd([
                directory.join(name).as_os_str(),
                "-o".as_ref(),
                compressed.as_os_str(),
            ])
            .await?;
            let file = std::fs::File::open(&compressed)?;
            let length = usize::try_from(file.metadata()?.len())?;
            let object = format!("{snapshot}{build}/{name}.zst");
            let payload = Payload::from_file(Arc::new(file), length);
            ensure!(
                self.bucket.compare_and_swap(&object, None, payload).await?,
                "{object} exists"
            );
            tokio::fs::remove_file(&compressed).await?;
        }
        self.publish(&snapshot, Some(build)).await
    }

    pub async fn mark_unsnapshottable(&self, size: VmSize, key: &str) -> Result<()> {
        self.publish(&prefix(&self.runtime, size, key), None).await
    }

    /// A manifest another build published first stays: both describe the same snapshot.
    async fn publish(&self, snapshot: &str, build: Option<String>) -> Result<()> {
        let manifest = encode(&Manifest { build })?;
        let key = format!("{snapshot}{MANIFEST}");
        self.bucket.compare_and_swap(&key, None, manifest).await?;
        Ok(())
    }

    /// The compressed bytes fetched, or `None` when no snapshot is published.
    pub async fn download(&self, size: VmSize, key: &str, into: &Path) -> Result<Option<u64>> {
        let Some(Manifest { build: Some(build) }) = self.manifest(size, key).await? else {
            return Ok(None);
        };
        let snapshot = prefix(&self.runtime, size, key);
        let mut bytes = 0;
        for name in FILES {
            let compressed = into.join(format!("{name}.zst"));
            let object = format!("{snapshot}{build}/{name}.zst");
            self.bucket
                .download_to(&object, &compressed)
                .await?
                .with_context(|| format!("{object} is missing"))?;
            bytes += tokio::fs::metadata(&compressed).await?.len();
            let to = into.join(name);
            zstd([
                "-d".as_ref(),
                "--rm".as_ref(),
                compressed.as_os_str(),
                "-o".as_ref(),
                to.as_os_str(),
            ])
            .await?;
        }
        Ok(Some(bytes))
    }

    async fn manifest(&self, size: VmSize, key: &str) -> Result<Option<Manifest>> {
        let key = format!("{}{MANIFEST}", prefix(&self.runtime, size, key));
        match self.bucket.get(&key).await? {
            Some(object) => Ok(Some(serde_json::from_slice(&object.bytes.to_bytes()?)?)),
            None => Ok(None),
        }
    }
}

/// Decompressing to a file leaves runs of zeros as holes.
async fn zstd<const N: usize>(args: [&OsStr; N]) -> Result<()> {
    let status = tokio::process::Command::new("zstd")
        .args(["-q", "-f"])
        .args(args)
        .status()
        .await
        .context("run zstd")?;
    ensure!(status.success(), "zstd failed");
    Ok(())
}

/// Leaves out the node's code cache address and vCPUs: restored VMs never fetch code, and the
/// size carries the vCPUs.
pub(super) fn runtime_digest(config: &SandboxdConfig) -> Result<String> {
    let mut hash = Digest::new(&SHA256);
    for image in [
        &config.images.firecracker,
        &config.images.kernel,
        &config.images.rootfs,
    ] {
        hash.update(file_sha256(image)?.as_bytes());
    }
    let guest = &config.guest;
    let host_kernel = std::fs::read_to_string("/proc/sys/kernel/osrelease").unwrap_or_default();
    hash.update(
        format!(
            "{}\0{}\0{:?}\0{:?}\0{}\0{}\0{host_kernel}",
            guest.dns,
            guest.control_plane_url,
            guest.otlp_endpoint,
            guest.boot_args_extra,
            config.huge_pages,
            cpu_model(),
        )
        .as_bytes(),
    );
    Ok(URL_SAFE_NO_PAD.encode(hash.finish())[..22].to_owned())
}

fn cpu_model() -> String {
    let cpuinfo = std::fs::read_to_string("/proc/cpuinfo").unwrap_or_default();
    let first = cpuinfo.lines().take_while(|line| !line.is_empty());
    first
        .filter(|line| line.starts_with("model name") || line.starts_with("flags"))
        .collect::<Vec<_>>()
        .join("\n")
}

fn file_sha256(path: &Path) -> Result<String> {
    let mut file = BufReader::with_capacity(1 << 20, std::fs::File::open(path)?);
    let mut hash = Digest::new(&SHA256);
    loop {
        let buffer = file.fill_buf()?;
        if buffer.is_empty() {
            return Ok(URL_SAFE_NO_PAD.encode(hash.finish()));
        }
        hash.update(buffer);
        let read = buffer.len();
        file.consume(read);
    }
}

pub(super) fn staging(root: &Path) -> PathBuf {
    root.join("staging")
        .join(uuid::Uuid::new_v4().simple().to_string())
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/snapshot_store.rs"]
mod tests;
