//! A template's memory file, kept sparse.

use std::{
    fs::File,
    io,
    os::unix::fs::{FileExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result};
use nix::libc;

use super::jail::open_guest_file;

const CHUNK_BYTES: usize = 1 << 20;
const PAGE_BYTES: usize = 4096;

/// Rewrites `memory` without its pages of zeros: Firecracker writes every page of a full snapshot,
/// and a hole reads back the same without taking disk or being copied.
pub(super) async fn drop_zero_pages(memory: PathBuf) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        let sparse = memory.with_extension("sparse");
        let (from, to) = (open_guest_file(&memory)?, create_in_jail(&sparse)?);
        to.set_len(from.metadata()?.len())?;
        copy_nonzero_pages(&from, &to).context("drop zero pages")?;
        to.sync_data()?;
        Ok(std::fs::rename(sparse, memory)?)
    })
    .await?
}

/// The VM's user owns the directory and could have left a link where the file goes.
fn create_in_jail(path: &Path) -> io::Result<File> {
    let _ = std::fs::remove_file(path);
    File::options()
        .write(true)
        .create_new(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
}

fn copy_nonzero_pages(from: &File, to: &File) -> io::Result<()> {
    let length = from.metadata()?.len();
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
