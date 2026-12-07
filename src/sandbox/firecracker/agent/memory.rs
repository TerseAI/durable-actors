//! A suspended VM's memory is the file the VM was restored from with the pages it changed since.
//! Firecracker writes those pages alone, as a sparse file; this lays them over the first.

use std::{fs::File, io, os::unix::fs::FileExt, path::PathBuf};

use anyhow::{Context, Result};
use nix::{
    errno::Errno,
    unistd::{Whence, lseek},
};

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

/// Copies `memory` to `copy`, leaving its holes as holes.
pub(super) async fn copy(memory: PathBuf, copy: PathBuf) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        let (from, to) = (File::open(&memory)?, File::create(&copy)?);
        to.set_len(from.metadata()?.len())?;
        overlay(&from, &to).context("copy memory")?;
        Ok(())
    })
    .await?
}

/// Writes the pages `changes` holds into `memory`, in place, and returns how many bytes changed.
/// Sharing `memory`'s blocks with another file instead would leave the result out of the page
/// cache, and its next VM would read it all back from disk.
pub(super) async fn apply(changes: PathBuf, memory: PathBuf) -> Result<u64> {
    tokio::task::spawn_blocking(move || {
        let target = File::options().write(true).open(&memory)?;
        let changed = overlay(&File::open(&changes)?, &target).context("lay changed pages")?;
        target.sync_data()?;
        Ok(changed)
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

/// Copies every range of `changes` that holds data to the same place in `target`.
fn overlay(changes: &File, target: &File) -> io::Result<u64> {
    let length = changes.metadata()?.len();
    let mut written = 0;
    let mut hole = 0;
    while let Some(data) = seek(changes, hole, Whence::SeekData)? {
        hole = seek(changes, data, Whence::SeekHole)?.unwrap_or(length);
        copy_range(changes, target, data, hole)?;
        written += hole - data;
    }
    Ok(written)
}

/// The next offset of `whence`'s kind at or after `from`, or `None` past the last one.
fn seek(file: &File, from: u64, whence: Whence) -> io::Result<Option<u64>> {
    match lseek(file, from as i64, whence) {
        Ok(offset) => Ok(Some(offset as u64)),
        Err(Errno::ENXIO) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn copy_range(from: &File, to: &File, start: u64, end: u64) -> io::Result<()> {
    let mut buffer = vec![0; CHUNK_BYTES];
    let mut offset = start;
    while offset < end {
        let wanted = CHUNK_BYTES.min((end - offset) as usize);
        from.read_exact_at(&mut buffer[..wanted], offset)?;
        to.write_all_at(&buffer[..wanted], offset)?;
        offset += wanted as u64;
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/memory.rs"]
mod tests;
