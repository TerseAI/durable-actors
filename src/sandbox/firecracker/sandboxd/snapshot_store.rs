//! Size snapshots are built once per sandboxd release and node type, then shared through object
//! storage, so a joining node downloads them instead of booting a VM per size.

use std::{
    fs::{File, Permissions},
    io::{Read, Write},
    os::unix::fs::{FileExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result, bail, ensure};
use aws_lc_rs::digest::{Context as Hash, SHA256};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};

use super::config::SandboxdConfig;
use crate::{
    bucket::{Bucket, GcsBucket},
    sandbox::firecracker::size::VmSize,
};

const BLOCK: usize = 4096;
const MAX_VMSTATE: u64 = 64 << 20;
const MAX_EXTENT: usize = 1 << 20;

#[derive(Clone)]
pub(super) struct SnapshotStore {
    bucket: Arc<dyn Bucket>,
    prefix: String,
}

impl SnapshotStore {
    pub async fn connect(config: &SandboxdConfig, boot_args: &str) -> Result<Option<Self>> {
        let Some(bucket) = &config.snapshot_bucket else {
            return Ok(None);
        };
        let release = release_key(config, boot_args).await?;
        Ok(Some(Self::new(
            Arc::new(GcsBucket::new(bucket).await?),
            &release,
        )))
    }

    pub fn new(bucket: Arc<dyn Bucket>, release: &str) -> Self {
        Self {
            bucket,
            prefix: format!("size-snapshots/{release}/"),
        }
    }

    /// Returns whether the bucket had the size, now unpacked into `directory`.
    pub async fn fetch(&self, size: VmSize, directory: &Path, memory_mode: u32) -> Result<bool> {
        let packed = directory.with_extension("zst");
        if let Some(parent) = packed.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        remove(&packed).await?;
        if self
            .bucket
            .download_to(&self.key(size), &packed)
            .await?
            .is_none()
        {
            return Ok(false);
        }
        let directory = directory.to_owned();
        let unpacked = packed.clone();
        tokio::task::spawn_blocking(move || {
            unpack(File::open(&unpacked)?, &directory, memory_mode)
        })
        .await??;
        remove(&packed).await?;
        Ok(true)
    }

    /// Returns whether another node had recorded the size's hot pages, now at `hot`.
    pub async fn fetch_hot(&self, size: VmSize, hot: &Path) -> Result<bool> {
        let Some(object) = self.bucket.get(&self.hot_key(size, hot)).await? else {
            return Ok(false);
        };
        let pending = hot.with_extension("download");
        tokio::fs::write(&pending, object.bytes.to_bytes()?).await?;
        tokio::fs::rename(&pending, hot).await?;
        Ok(true)
    }

    pub async fn publish_hot(&self, size: VmSize, hot: &Path) -> Result<()> {
        let recorded = tokio::fs::read(hot).await?;
        self.bucket
            .compare_and_swap(&self.hot_key(size, hot), None, recorded.into())
            .await?;
        Ok(())
    }

    /// The first node to publish a size wins; the others keep their own equivalent build.
    pub async fn publish(&self, size: VmSize, directory: PathBuf) -> Result<()> {
        let packed = tokio::task::spawn_blocking(move || pack(&directory)).await??;
        self.bucket
            .compare_and_swap(&self.key(size), None, packed.into())
            .await?;
        Ok(())
    }

    fn key(&self, size: VmSize) -> String {
        format!("{}{}.v2.zst", self.prefix, size.key())
    }

    /// Named by the local file, whose name changes when what a restore records changes.
    fn hot_key(&self, size: VmSize, hot: &Path) -> String {
        let name = hot.file_name().unwrap_or_default().to_string_lossy();
        format!("{}{}.{name}", self.prefix, size.key())
    }
}

/// What a restored snapshot depends on: the VMM, guest kernel and root (digested when the image
/// is built), how the guest boots, and the host's CPU and kernel.
async fn release_key(config: &SandboxdConfig, boot_args: &str) -> Result<String> {
    let images = tokio::fs::read_to_string(&config.images.digest)
        .await
        .with_context(|| format!("read {}", config.images.digest.display()))?;
    let mut hash = Hash::new(&SHA256);
    for part in [
        images.trim(),
        boot_args,
        &config.huge_pages.to_string(),
        &cpu_model()?,
        std::fs::read_to_string("/proc/sys/kernel/osrelease")?.trim(),
    ] {
        hash.update(part.as_bytes());
        hash.update(b"\n");
    }
    Ok(URL_SAFE_NO_PAD.encode(&hash.finish().as_ref()[..16]))
}

fn cpu_model() -> Result<String> {
    std::fs::read_to_string("/proc/cpuinfo")?
        .lines()
        .find(|line| line.starts_with("model name"))
        .map(str::to_owned)
        .context("no CPU model in /proc/cpuinfo")
}

/// The vmstate's length, the vmstate, the memory's length, then each run of non-zero memory as
/// offset, length and bytes, in one zstd stream: one object, so concurrent builders never publish
/// halves of different snapshots, and unpacking touches only the memory the guest wrote.
pub(super) fn pack(directory: &Path) -> Result<Vec<u8>> {
    let vmstate = std::fs::read(directory.join("vmstate"))?;
    let mut memory = File::open(directory.join("memory"))?;
    let mut encoder = zstd::Encoder::new(Vec::new(), 3)?;
    encoder.write_all(&(vmstate.len() as u64).to_le_bytes())?;
    encoder.write_all(&vmstate)?;
    encoder.write_all(&memory.metadata()?.len().to_le_bytes())?;
    write_extents(&mut memory, &mut encoder)?;
    Ok(encoder.finish()?)
}

fn write_extents(memory: &mut File, packed: &mut impl Write) -> Result<()> {
    let mut buffer = vec![0; MAX_EXTENT];
    let (mut extent, mut start, mut offset) = (Vec::with_capacity(MAX_EXTENT), 0, 0);
    loop {
        let filled = fill(memory, &mut buffer)?;
        if filled == 0 {
            return write_extent(packed, start, &extent);
        }
        for block in buffer[..filled].chunks(BLOCK) {
            let written = block.iter().any(|byte| *byte != 0);
            if !written || extent.len() == MAX_EXTENT {
                write_extent(packed, start, &extent)?;
                extent.clear();
            }
            if written {
                if extent.is_empty() {
                    start = offset;
                }
                extent.extend_from_slice(block);
            }
            offset += block.len() as u64;
        }
    }
}

fn write_extent(packed: &mut impl Write, offset: u64, extent: &[u8]) -> Result<()> {
    if !extent.is_empty() {
        packed.write_all(&offset.to_le_bytes())?;
        packed.write_all(&(extent.len() as u64).to_le_bytes())?;
        packed.write_all(extent)?;
    }
    Ok(())
}

/// Guest memory is mostly zeros, which stay holes instead of gigabytes of writes.
pub(super) fn unpack(packed: impl Read, directory: &Path, memory_mode: u32) -> Result<()> {
    if directory.exists() {
        std::fs::remove_dir_all(directory)?;
    }
    std::fs::create_dir_all(directory)?;
    let mut decoder = zstd::Decoder::new(packed)?;
    let length = read_u64(&mut decoder)?;
    ensure!(
        length <= MAX_VMSTATE,
        "size snapshot vmstate is {length} bytes"
    );
    let mut vmstate = vec![0; usize::try_from(length)?];
    decoder.read_exact(&mut vmstate)?;
    let vmstate_path = directory.join("vmstate");
    std::fs::write(&vmstate_path, vmstate)?;
    std::fs::set_permissions(vmstate_path, Permissions::from_mode(0o444))?;
    let memory_path = directory.join("memory");
    let memory = File::create_new(&memory_path)?;
    let size = read_u64(&mut decoder)?;
    read_extents(&mut decoder, &memory, size)?;
    memory.set_len(size)?;
    memory.sync_all()?;
    std::fs::set_permissions(memory_path, Permissions::from_mode(memory_mode))?;
    Ok(())
}

fn read_extents(packed: &mut impl Read, memory: &File, size: u64) -> Result<()> {
    let mut buffer = vec![0; MAX_EXTENT];
    loop {
        let mut header = [0; 16];
        match fill(packed, &mut header)? {
            0 => return Ok(()),
            16 => {}
            read => bail!("size snapshot ends inside an extent header ({read} bytes)"),
        }
        let offset = u64::from_le_bytes(header[..8].try_into()?);
        let length = usize::try_from(u64::from_le_bytes(header[8..].try_into()?))?;
        ensure!(
            length <= MAX_EXTENT && offset + length as u64 <= size,
            "size snapshot extent {offset}+{length} is outside its {size}-byte memory"
        );
        packed.read_exact(&mut buffer[..length])?;
        memory.write_all_at(&buffer[..length], offset)?;
    }
}

fn read_u64(source: &mut impl Read) -> Result<u64> {
    let mut bytes = [0; 8];
    source.read_exact(&mut bytes)?;
    Ok(u64::from_le_bytes(bytes))
}

fn fill(source: &mut impl Read, buffer: &mut [u8]) -> Result<usize> {
    let mut filled = 0;
    while filled < buffer.len() {
        match source.read(&mut buffer[filled..])? {
            0 => break,
            read => filled += read,
        }
    }
    Ok(filled)
}

async fn remove(path: &Path) -> Result<()> {
    match tokio::fs::remove_file(path).await {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error.into()),
        _ => Ok(()),
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/snapshot_store.rs"]
mod tests;
