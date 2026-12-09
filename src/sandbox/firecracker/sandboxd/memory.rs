//! A size snapshot's memory file, kept sparse.

use std::{fs::File, io, os::unix::fs::FileExt, path::PathBuf};

use anyhow::{Context, Result};

const CHUNK_BYTES: usize = 1 << 20;
const PAGE_BYTES: usize = 4096;

/// Rewrites `memory` without its pages of zeros: Firecracker writes every page of a full snapshot,
/// and a hole reads back the same without taking disk or being copied.
pub(super) async fn drop_zero_pages(memory: PathBuf) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        let sparse = memory.with_extension("sparse");
        let (from, to) = (File::open(&memory)?, File::create(&sparse)?);
        to.set_len(from.metadata()?.len())?;
        copy_nonzero_pages(&from, &to).context("drop zero pages")?;
        to.sync_data()?;
        Ok(std::fs::rename(sparse, memory)?)
    })
    .await?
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
