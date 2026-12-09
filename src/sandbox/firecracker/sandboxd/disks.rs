use std::{
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use anyhow::{Context, Result, ensure};

pub(super) struct BlankDisks {
    image: PathBuf,
    directory: PathBuf,
    target: usize,
    next: AtomicU64,
    ready: Mutex<Vec<PathBuf>>,
    refilling: AtomicBool,
}

impl BlankDisks {
    pub fn new(image: PathBuf, directory: PathBuf, target: usize) -> Arc<Self> {
        Arc::new(Self {
            image,
            directory,
            target,
            next: AtomicU64::new(0),
            ready: Mutex::default(),
            refilling: AtomicBool::new(false),
        })
    }

    pub async fn take(self: &Arc<Self>) -> Result<PathBuf> {
        let ready = self.ready.lock().unwrap().pop();
        tokio::spawn(self.clone().refill());
        match ready {
            Some(disk) => Ok(disk),
            None => self.copy().await,
        }
    }

    pub async fn refill(self: Arc<Self>) {
        if self.refilling.swap(true, Ordering::AcqRel) {
            return;
        }
        while self.ready.lock().unwrap().len() < self.target {
            match self.copy().await {
                Ok(disk) => self.ready.lock().unwrap().push(disk),
                Err(error) => {
                    tracing::warn!(error = %format!("{error:#}"), "blank disk not copied");
                    break;
                }
            }
        }
        self.refilling.store(false, Ordering::Release);
    }

    async fn copy(&self) -> Result<PathBuf> {
        tokio::fs::create_dir_all(&self.directory).await?;
        let disk = self.directory.join(format!(
            "slot-{}.img",
            self.next.fetch_add(1, Ordering::Relaxed)
        ));
        copy_sparse(&self.image, &disk).await?;
        Ok(disk)
    }
}

/// The disk image is mostly holes; a plain copy would write them all out.
pub(super) async fn copy_sparse(from: &Path, to: &Path) -> Result<()> {
    let status = tokio::process::Command::new("cp")
        .arg("--sparse=always")
        .arg(from)
        .arg(to)
        .status()
        .await
        .context("copy a disk image")?;
    ensure!(status.success(), "copy of {} failed", from.display());
    Ok(())
}

/// A full snapshot writes every page; runs of zeros become holes, in place.
pub(super) async fn dig_holes(path: &Path) -> Result<()> {
    let status = tokio::process::Command::new("fallocate")
        .arg("--dig-holes")
        .arg(path)
        .status()
        .await
        .context("dig holes in a snapshot")?;
    ensure!(status.success(), "fallocate on {} failed", path.display());
    Ok(())
}
