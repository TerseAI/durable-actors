//! Copies of the snapshot files a VM wrote, made outside its jail and kept sparse.

use std::{
    fs::File,
    io,
    os::unix::fs::{FileExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};

use super::jail::open_guest_file;

const CHUNK_BYTES: usize = 1 << 20;
const PAGE_BYTES: usize = 4096;

/// Copies the file a VM wrote at `from` to `to`, in a directory the agent alone writes, without
/// its pages of zeros: Firecracker writes every page of a full snapshot, and a hole reads back
/// the same without taking disk or being copied. The VM's user could keep the file it wrote open
/// or put another in its place while it moves, so VMs restore from the copy: a file of the
/// agent's own that `mode` lets them read and nobody write. A file over `max_bytes` is refused.
pub(super) async fn copy_sparse(
    from: PathBuf,
    to: PathBuf,
    mode: u32,
    max_bytes: u64,
) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        let from = open_guest_file(&from).with_context(|| format!("open {}", from.display()))?;
        let length = from.metadata()?.len();
        ensure!(length <= max_bytes, "the VM wrote a file of {length} bytes");
        let pending = to.with_extension("pending");
        let copy = create(&pending, mode)?;
        copy.set_len(length)?;
        copy_nonzero_pages(&from, &copy, length).context("drop zero pages")?;
        copy.sync_data()?;
        Ok(std::fs::rename(pending, to)?)
    })
    .await?
}

fn create(path: &Path, mode: u32) -> io::Result<File> {
    let _ = std::fs::remove_file(path);
    let file = File::options()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(path)?;
    file.set_permissions(PermissionsExt::from_mode(mode))?;
    Ok(file)
}

fn copy_nonzero_pages(from: &File, to: &File, length: u64) -> io::Result<()> {
    let mut buffer = vec![0; CHUNK_BYTES];
    let mut offset = 0;
    while offset < length {
        let wanted = CHUNK_BYTES.min((length - offset) as usize);
        from.read_exact_at(&mut buffer[..wanted], offset)?;
        for (index, page) in buffer[..wanted].chunks(PAGE_BYTES).enumerate() {
            if page.iter().any(|byte| *byte != 0) {
                to.write_all_at(page, offset + (index * PAGE_BYTES) as u64)?;
            }
        }
        offset += wanted as u64;
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/memory.rs"]
mod tests;
