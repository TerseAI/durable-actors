//! A deployment's code as a read-only disk image: a squashfs of its bundle's files, which the
//! deployment's VMs attach and mount at `/customer`. What a VM reads of it is file cache, which
//! the node shares between the deployment's VMs and a guest drops when it needs the memory.

use std::{
    collections::HashMap,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Stdio,
};

use anyhow::{Context, Result, ensure};
use tokio::process::Command;

use super::config::AgentConfig;

/// The image's name in a jail and beside a deployment's snapshot.
pub(super) const NAME: &str = "code.img";
/// Every image is this long, sparse past its files: a restored guest keeps the size of the disk
/// its template had, so the disk a VM is given in its place must have the same.
const CAPACITY_BYTES: u64 = 1 << 30;
/// The user the guest's host runs as, which owns every file in the image. Its executor, another
/// user, reads them.
const GUEST_UID: &str = "10000";

/// The disk of a VM that installs its own code: templates boot with it, so every VM has the
/// drive.
pub(super) fn empty(config: &AgentConfig) -> PathBuf {
    config.local_images().join(NAME)
}

/// Builds the image of `files`, each at its path in the bundle, at `image`.
pub(super) async fn build(files: &HashMap<String, Vec<u8>>, image: &Path) -> Result<()> {
    let directory = image.parent().context("code disk has no directory")?;
    tokio::fs::create_dir_all(directory).await?;
    let staged = tempfile::tempdir_in(directory)?;
    write_files(staged.path(), files).await?;
    let pending = image.with_extension("pending");
    pack(staged.path(), &pending).await?;
    pad(&pending).await?;
    tokio::fs::rename(pending, image).await?;
    Ok(())
}

/// The image keeps each file's mode. The host owns the files and its executor, another user, reads
/// them, so every file is 0644 and every directory 0755, the staging directory's own 0700 included.
async fn write_files(root: &Path, files: &HashMap<String, Vec<u8>>) -> Result<()> {
    for (path, bytes) in files {
        crate::bundle::validate_path(path)?;
        let file = root.join(path);
        tokio::fs::create_dir_all(file.parent().context("code file has no directory")?).await?;
        tokio::fs::write(&file, bytes).await?;
        set_mode(&file, 0o644).await?;
        for directory in file
            .ancestors()
            .skip(1)
            .take_while(|dir| dir.starts_with(root))
        {
            set_mode(directory, 0o755).await?;
        }
    }
    Ok(())
}

async fn set_mode(path: &Path, mode: u32) -> Result<()> {
    tokio::fs::set_permissions(path, PermissionsExt::from_mode(mode))
        .await
        .with_context(|| format!("set the mode of {}", path.display()))
}

/// Stored uncompressed, so importing the code costs a VM's start no decompression.
async fn pack(root: &Path, image: &Path) -> Result<()> {
    let packed = Command::new("mksquashfs")
        .arg(root)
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

/// Extends the image to the size every VM's code disk has and makes it read-only: it is linked
/// into jails, whose VMs must not be able to change it.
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
