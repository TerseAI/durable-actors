use std::{
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Stdio,
};

use anyhow::{Context, Result, ensure};
use tokio::process::Command;

use super::config::SandboxdConfig;
use crate::bundle::{ActorBundle, MARKER};

pub(super) const NAME: &str = "code.img";
/// A restored guest keeps the disk size its snapshot saw, so every image has this size.
const CAPACITY_BYTES: u64 = 1 << 30;
const GUEST_UID: &str = "10000";

pub(super) fn empty(config: &SandboxdConfig) -> PathBuf {
    config.local_images().join(NAME)
}

pub(super) async fn build_empty(config: &SandboxdConfig) -> Result<()> {
    let image = empty(config);
    let files = tempfile::tempdir_in(image.parent().context("images have a directory")?)?;
    write(files.path(), &image).await
}

pub(super) async fn build(files: &Path, bundle: &ActorBundle, image: &Path) -> Result<()> {
    tokio::fs::write(files.join(MARKER), bundle.key()).await?;
    write(files, image).await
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
    if file.metadata().await?.len() > CAPACITY_BYTES {
        let error = anyhow::anyhow!("the code does not fit a code disk");
        return Err(error.context(super::deployment_snapshots::Unsnapshottable));
    }
    file.set_len(CAPACITY_BYTES).await?;
    file.set_permissions(PermissionsExt::from_mode(0o444))
        .await?;
    Ok(())
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/code_disk.rs"]
mod tests;
