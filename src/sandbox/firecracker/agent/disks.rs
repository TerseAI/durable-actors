//! Copies of the empty slot image made ahead of time, so a new actor's VM doesn't wait on one.

use std::{
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use anyhow::{Context, Result, ensure};

pub(super) struct EmptyDisks {
    template: PathBuf,
    directory: PathBuf,
    target: usize,
    next: AtomicU64,
    stock: Mutex<Vec<PathBuf>>,
    stocking: AtomicBool,
}

impl EmptyDisks {
    pub fn new(template: PathBuf, directory: PathBuf, target: usize) -> Arc<Self> {
        Arc::new(Self {
            template,
            directory,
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
                    tracing::warn!(error = %format!("{error:#}"), "empty slot disk not stocked");
                    break;
                }
            }
        }
        self.stocking.store(false, Ordering::Release);
    }

    async fn copy(&self) -> Result<PathBuf> {
        tokio::fs::create_dir_all(&self.directory).await?;
        let disk = self.directory.join(format!(
            "slot-{}.img",
            self.next.fetch_add(1, Ordering::Relaxed)
        ));
        copy_image(&self.template, &disk).await?;
        Ok(disk)
    }
}

/// Copies the empty slot image at `template` to `disk`, holes and all.
pub(super) async fn copy_image(template: &Path, disk: &Path) -> Result<()> {
    let status = tokio::process::Command::new("cp")
        .arg("--sparse=always")
        .arg(template)
        .arg(disk)
        .status()
        .await
        .context("copy the empty slot disk")?;
    ensure!(status.success(), "copy of the empty slot disk failed");
    Ok(())
}
