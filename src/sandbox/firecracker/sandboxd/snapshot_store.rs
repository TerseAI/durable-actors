//! Deployment snapshots are built once and shared through a bucket only sandboxd may read: their
//! memory holds the project's secrets.

use std::{
    collections::HashSet,
    fs::File,
    io::{BufRead, BufReader, Read, Seek, SeekFrom, Write},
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
    sandbox::firecracker::size::VmSize,
};

const FILES: [&str; 3] = ["vmstate", "memory", code_disk::NAME];
const MANIFEST: &str = "manifest.json";
const CHUNK: usize = 1 << 20;

pub(super) struct SnapshotStore {
    bucket: Arc<dyn Bucket>,
    runtime: String,
    code: Option<google_cloud_storage::client::Storage>,
}

#[derive(Serialize, Deserialize)]
struct Manifest {
    #[serde(default)]
    build: String,
    #[serde(default)]
    files: Vec<Stored>,
    #[serde(default)]
    unsnapshottable: bool,
}

#[derive(Serialize, Deserialize)]
struct Stored {
    name: String,
    sha256: String,
    bytes: u64,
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

    pub async fn install_code(&self, bundle: &ActorBundle, root: &Path) -> Result<()> {
        let storage = self.code.as_ref().context("no storage to read code from")?;
        bundle.install(root, storage, None).await?;
        Ok(())
    }

    pub fn prefix(&self, size: VmSize, key: &str) -> String {
        format!("{}/{}/{key}/", self.runtime, size.key())
    }

    pub async fn has(&self, size: VmSize, key: &str) -> Result<bool> {
        let manifest = format!("{}{MANIFEST}", self.prefix(size, key));
        Ok(self.bucket.get(&manifest).await?.is_some())
    }

    pub async fn upload(&self, size: VmSize, key: &str, directory: &Path) -> Result<()> {
        let prefix = self.prefix(size, key);
        let build = uuid::Uuid::new_v4().simple().to_string();
        let mut files = Vec::new();
        for name in FILES {
            let compressed = directory.join(format!("{name}.zst"));
            let (from, to) = (directory.join(name), compressed.clone());
            let (sha256, bytes) =
                tokio::task::spawn_blocking(move || compress(&from, &to)).await??;
            let payload = Payload::from_file(Arc::new(File::open(&compressed)?), bytes as usize);
            let object = format!("{prefix}{build}/{name}.zst");
            ensure!(
                self.bucket.compare_and_swap(&object, None, payload).await?,
                "{object} exists"
            );
            tokio::fs::remove_file(&compressed).await?;
            let name = name.to_owned();
            files.push(Stored {
                name,
                sha256,
                bytes,
            });
        }
        self.publish(
            &prefix,
            &Manifest {
                build,
                files,
                unsnapshottable: false,
            },
        )
        .await
    }

    pub async fn mark_unsnapshottable(&self, size: VmSize, key: &str) -> Result<()> {
        let manifest = Manifest {
            build: String::new(),
            files: Vec::new(),
            unsnapshottable: true,
        };
        self.publish(&self.prefix(size, key), &manifest).await
    }

    /// A manifest another build published first stays: both describe the same snapshot.
    async fn publish(&self, prefix: &str, manifest: &Manifest) -> Result<()> {
        let manifest_key = format!("{prefix}{MANIFEST}");
        self.bucket
            .compare_and_swap(&manifest_key, None, encode(manifest)?)
            .await?;
        Ok(())
    }

    pub async fn download(&self, size: VmSize, key: &str, into: &Path) -> Result<bool> {
        let prefix = self.prefix(size, key);
        let Some(object) = self.bucket.get(&format!("{prefix}{MANIFEST}")).await? else {
            return Ok(false);
        };
        let manifest: Manifest = serde_json::from_slice(&object.bytes.to_bytes()?)?;
        if manifest.unsnapshottable {
            return Ok(false);
        }
        let mut names: Vec<&str> = manifest
            .files
            .iter()
            .map(|file| file.name.as_str())
            .collect();
        names.sort_unstable();
        let mut expected = FILES;
        expected.sort_unstable();
        ensure!(
            names == expected,
            "the snapshot's manifest lists other files"
        );
        for file in manifest.files {
            let compressed = into.join(format!("{}.zst", file.name));
            let object = format!("{prefix}{}/{}.zst", manifest.build, file.name);
            self.bucket
                .download_to(&object, &compressed)
                .await?
                .with_context(|| format!("{object} is missing"))?;
            let to = into.join(&file.name);
            tokio::task::spawn_blocking(move || decompress(&compressed, &to, &file)).await??;
        }
        Ok(true)
    }

    pub async fn retain(&self, wanted: &HashSet<String>) -> Result<HashSet<String>> {
        let objects = self.bucket.list(&format!("{}/", self.runtime)).await?;
        let mut present = HashSet::new();
        for object in &objects {
            let Some(prefix) = snapshot_prefix(object) else {
                continue;
            };
            if !wanted.contains(prefix) {
                self.bucket.delete(object).await?;
            } else if object.ends_with(MANIFEST) {
                present.insert(prefix.to_owned());
            }
        }
        Ok(present)
    }
}

/// `<runtime>/<size>/<key>/`
fn snapshot_prefix(object: &str) -> Option<&str> {
    let end = object.match_indices('/').nth(2)?.0;
    Some(&object[..=end])
}

/// What a deployment snapshot can only be restored on: the same Firecracker, guest kernel and
/// root filesystem, guest settings and CPU model.
pub(super) fn runtime_digest(config: &SandboxdConfig) -> Result<String> {
    let mut hash = Digest::new(&SHA256);
    for image in [
        &config.images.firecracker,
        &config.images.kernel,
        &config.images.rootfs,
    ] {
        hash.update(file_sha256(image)?.0.as_bytes());
    }
    let guest = &config.guest;
    hash.update(
        format!(
            "{}\0{}\0{:?}\0{:?}\0{}\0{}",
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

fn compress(from: &Path, to: &Path) -> Result<(String, u64)> {
    let mut input = BufReader::with_capacity(CHUNK, File::open(from)?);
    let mut encoder = zstd::Encoder::new(File::create_new(to)?, 3)?;
    std::io::copy(&mut input, &mut encoder)?;
    encoder.finish()?.sync_all()?;
    file_sha256(to)
}

/// Runs of zeros stay holes, so memory the guest never wrote takes no disk.
fn decompress(from: &Path, to: &Path, stored: &Stored) -> Result<()> {
    ensure!(
        file_sha256(from)? == (stored.sha256.clone(), stored.bytes),
        "{} does not match its manifest",
        stored.name
    );
    let mut decoder = zstd::Decoder::new(File::open(from)?)?;
    let mut output = File::create_new(to)?;
    let mut chunk = vec![0; CHUNK];
    let mut length = 0;
    loop {
        let read = fill(&mut decoder, &mut chunk)?;
        if read == 0 {
            break;
        }
        match chunk[..read].iter().all(|byte| *byte == 0) {
            true => output.seek(SeekFrom::Current(read as i64)).map(drop)?,
            false => output.write_all(&chunk[..read])?,
        }
        length += read as u64;
    }
    output.set_len(length)?;
    std::fs::remove_file(from)?;
    Ok(())
}

fn fill(reader: &mut impl Read, buffer: &mut [u8]) -> std::io::Result<usize> {
    let mut filled = 0;
    while filled < buffer.len() {
        match reader.read(&mut buffer[filled..])? {
            0 => break,
            read => filled += read,
        }
    }
    Ok(filled)
}

fn file_sha256(path: &Path) -> Result<(String, u64)> {
    let mut file = BufReader::with_capacity(CHUNK, File::open(path)?);
    let (mut hash, mut bytes) = (Digest::new(&SHA256), 0);
    loop {
        let buffer = file.fill_buf()?;
        if buffer.is_empty() {
            return Ok((URL_SAFE_NO_PAD.encode(hash.finish()), bytes));
        }
        hash.update(buffer);
        let read = buffer.len();
        bytes += read as u64;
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
