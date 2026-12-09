//! A deployment's code as a read-only squashfs image that its VMs mount at `/customer`. What a VM
//! reads of it is file cache, which the guest can drop and the node shares between VMs.

use std::{
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Stdio,
};

use anyhow::{Context, Result, ensure};
use tokio::process::Command;

use super::config::SandboxdConfig;

pub(super) const NAME: &str = "code.img";
/// A restored guest keeps the disk size its snapshot saw, so every image has this one.
const CAPACITY_BYTES: u64 = 1 << 30;
/// The guest's host and executor user.
const GUEST_UID: &str = "10000";

/// Size snapshots boot with it, so every VM has the drive.
pub(super) fn empty(config: &SandboxdConfig) -> PathBuf {
    config.local_images().join(NAME)
}

pub(super) async fn build_empty(config: &SandboxdConfig) -> Result<()> {
    let image = empty(config);
    let files = tempfile::tempdir_in(image.parent().context("images have a directory")?)?;
    build(files.path(), &image).await
}

pub(super) async fn build(files: &Path, image: &Path) -> Result<()> {
    let pending = image.with_extension("pending");
    pack(files, &pending).await?;
    pad(&pending).await?;
    tokio::fs::rename(pending, image).await?;
    Ok(())
}

/// Uncompressed, so a VM's import pays for no decompression.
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

/// Read-only, as it is linked into jails.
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
