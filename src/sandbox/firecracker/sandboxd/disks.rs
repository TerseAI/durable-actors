//! Blank database disks copied ahead of time, so a new actor's VM doesn't wait on one.

use std::{
    path::PathBuf,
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
        let status = tokio::process::Command::new("cp")
            .arg("--sparse=always")
            .arg(&self.image)
            .arg(&disk)
            .status()
            .await
            .context("copy a blank disk")?;
        ensure!(status.success(), "copy of a blank disk failed");
        Ok(disk)
    }
}
