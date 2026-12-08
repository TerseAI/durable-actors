//! Copies of an empty disk image made ahead of time, so a VM doesn't wait on one: the slot a new
//! actor's database starts on, and the scratch disk every VM starts with.

use std::{
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use anyhow::{Context, Result, ensure};

/// The empty scratch image in the agent's local images.
pub(super) const SCRATCH_IMAGE: &str = "scratch.ext4";
/// A VM's scratch disk in its jail, deleted with the jail.
pub(super) const SCRATCH: &str = "scratch.img";

pub(super) struct EmptyDisks {
    template: PathBuf,
    directory: PathBuf,
    /// Names the copies, which share the stock's directory with other kinds.
    kind: &'static str,
    target: usize,
    next: AtomicU64,
    stock: Mutex<Vec<PathBuf>>,
    stocking: AtomicBool,
}

impl EmptyDisks {
    pub fn new(
        template: PathBuf,
        directory: PathBuf,
        kind: &'static str,
        target: usize,
    ) -> Arc<Self> {
        Arc::new(Self {
            template,
            directory,
            kind,
            target,
            next: AtomicU64::new(0),
            stock: Mutex::default(),
            stocking: AtomicBool::new(false),
        })
    }

    pub async fn take(self: &Arc<Self>) -> Result<PathBuf> {
        let stocked = self.stock.lock().unwrap().pop();
        tokio::spawn(self.clone().restock());
        match stocked {
            Some(disk) => Ok(disk),
            None => self.copy().await,
        }
    }

    pub async fn restock(self: Arc<Self>) {
        if self.stocking.swap(true, Ordering::AcqRel) {
            return;
        }
        while self.stock.lock().unwrap().len() < self.target {
            match self.copy().await {
                Ok(disk) => self.stock.lock().unwrap().push(disk),
                Err(error) => {
                    tracing::warn!(error = %format!("{error:#}"), kind = self.kind,
                        "empty disk not stocked");
                    break;
                }
            }
        }
        self.stocking.store(false, Ordering::Release);
    }

    async fn copy(&self) -> Result<PathBuf> {
        tokio::fs::create_dir_all(&self.directory).await?;
        let disk = self.directory.join(format!(
            "{}-{}.img",
            self.kind,
            self.next.fetch_add(1, Ordering::Relaxed)
        ));
        copy_image(&self.template, &disk).await?;
        Ok(disk)
    }
}

/// Copies the empty image at `template` to `disk`, holes and all.
pub(super) async fn copy_image(template: &Path, disk: &Path) -> Result<()> {
    let status = tokio::process::Command::new("cp")
        .arg("--sparse=always")
        .arg(template)
        .arg(disk)
        .status()
        .await
        .context("copy an empty disk")?;
    ensure!(status.success(), "copy of an empty disk failed");
    Ok(())
}

/// Makes the empty scratch image, `mib` long and sparse. Nothing on it outlives its VM, so it has
/// no journal, and the guest leaves its inode tables unzeroed rather than write them on each VM.
pub(super) async fn format_scratch(image: &Path, mib: u64) -> Result<()> {
    let _ = tokio::fs::remove_file(image).await;
    tokio::fs::File::create(image)
        .await?
        .set_len(mib << 20)
        .await?;
    let status = tokio::process::Command::new("mke2fs")
        .args("-q -t ext4 -F -m 0 -L scratch -O ^has_journal -E lazy_itable_init=1".split(' '))
        .arg(image)
        .status()
        .await
        .context("run mke2fs")?;
    ensure!(status.success(), "the scratch image was not formatted");
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
#[path = "../../../../tests/unit/sandbox/firecracker/disks.rs"]
mod tests;
