use std::{
    fs::File,
    io,
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::Stdio,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use nix::libc;
use reqwest::{Method, StatusCode};
use serde_json::Value;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
    process::{Child, Command},
};

use super::config::Images;
use crate::sandbox::firecracker::api::CreateVm;

/// The parent cgroup of every VM, outside the sandboxd pod's, so the kubelet never counts VM memory
/// against the sandboxd.
pub(super) const CGROUP_PARENT: &str = "firecracker";
const CGROUP_ROOT: &str = "/sys/fs/cgroup";
const FIRST_UID: u32 = 100_000;
const INIT_PORT: u32 = 9000;
/// Bounds a whole exchange with the guest's init, so a guest that stops answering can be abandoned.
const GUEST_REPLY_TIMEOUT: Duration = Duration::from_secs(120);
const MAX_API_ERROR: usize = 8 << 10;
const API_WAIT: Duration = Duration::from_secs(10);
/// Guests are untrusted, so their replies stay small.
const MAX_GUEST_REPLY: u64 = 64 << 10;
pub(super) const LOG_PORT: u32 = 9001;

#[derive(Clone)]
pub(super) struct Jail {
    pub id: String,
    pub root: PathBuf,
    uid: u32,
}

pub(super) struct Limits {
    pub cpu_millis: Option<u32>,
    pub cpu_weight: u32,
    pub memory_mib: u32,
}

impl Limits {
    /// Snapshot builds and standby VMMs yield the CPU to actors' VMs.
    pub fn idle(memory_mib: u32) -> Self {
        Self {
            cpu_weight: 1,
            ..Self::build(memory_mib)
        }
    }

    pub fn build(memory_mib: u32) -> Self {
        Self {
            cpu_millis: None,
            cpu_weight: 100,
            memory_mib,
        }
    }

    pub fn actor(request: &CreateVm, memory_mib: u32) -> Self {
        let cpu_weight = match request.reserved_cpu_millis() {
            0 => 100,
            millis => millis.clamp(1, 10_000) as u32,
        };
        Self {
            cpu_millis: request.resources.cpu_limit_millis,
            cpu_weight,
            memory_mib,
        }
    }
}

impl Jail {
    pub fn placeholder(base: &Path, id: &str, cell: u32) -> Self {
        Self {
            id: id.into(),
            root: base.join("firecracker").join(id).join("root"),
            uid: FIRST_UID + cell,
        }
    }

    pub async fn create(base: &Path, id: &str, cell: u32) -> Result<Self> {
        let jail = Self::placeholder(base, id, cell);
        if tokio::fs::try_exists(&jail.root).await? {
            tokio::fs::remove_dir_all(&jail.root).await?;
        }
        tokio::fs::create_dir_all(jail.root.join("run")).await?;
        for directory in [jail.root.join("run"), jail.root.clone()] {
            std::os::unix::fs::chown(&directory, Some(jail.uid), Some(jail.uid))?;
        }
        Ok(jail)
    }

    pub fn link(&self, from: &Path, name: &str) -> Result<()> {
        std::fs::hard_link(from, self.root.join(name))
            .with_context(|| format!("link {} into jail {}", from.display(), self.id))
    }

    /// Copies of the read-only images keep their mode, so it is set here.
    pub async fn adopt(&self, from: &Path, name: &str) -> Result<()> {
        std::os::unix::fs::chown(from, Some(self.uid), Some(self.uid))?;
        tokio::fs::set_permissions(from, std::os::unix::fs::PermissionsExt::from_mode(0o600))
            .await?;
        tokio::fs::rename(from, self.root.join(name)).await?;
        Ok(())
    }

    pub async fn seclude(&self) -> Result<()> {
        let directory = self.root.parent().context("a jail root has a parent")?;
        tokio::fs::set_permissions(directory, PermissionsExt::from_mode(0o700)).await?;
        Ok(())
    }

    pub fn path(&self, name: &str) -> PathBuf {
        self.root.join(name)
    }

    pub fn give(&self, name: &str) -> Result<()> {
        std::os::unix::fs::lchown(self.path(name), Some(self.uid), Some(self.uid))?;
        Ok(())
    }

    pub async fn spawn(&self, images: &Images, cell: u32, limits: &Limits) -> Result<Child> {
        let mut command = Command::new(&images.jailer);
        command
            .args(["--id", &self.id, "--exec-file"])
            .arg(&images.firecracker)
            .args([
                "--uid",
                &self.uid.to_string(),
                "--gid",
                &self.uid.to_string(),
            ])
            .arg("--chroot-base-dir")
            .arg(self.base())
            .args(["--netns", &format!("/var/run/netns/fc{cell}")])
            // With cgroup v2 and no --cgroup flag, the jailer creates no cgroup: it moves the
            // process into the cell's, which is reused because creating one took ~50 ms.
            .args(["--cgroup-version", "2", "--parent-cgroup"])
            .arg(format!("{CGROUP_PARENT}/{}", self.id));
        self.limit(limits).await?;
        let mut child = command
            .args([
                "--",
                "--api-sock",
                "/run/firecracker.socket",
                "--level",
                "Warning",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .context("start the jailer")?;
        until_accepting(&self.path("run/firecracker.socket"), &mut child).await?;
        Ok(child)
    }

    pub async fn api(&self, method: &str, path: &str, body: Value) -> Result<()> {
        // The socket carries plain HTTP, and loading TLS roots would cost each client ~1 ms.
        let client = reqwest::Client::builder()
            .unix_socket(self.path("run/firecracker.socket"))
            .tls_certs_only([])
            .build()?;
        let mut response = client
            .request(
                Method::from_bytes(method.as_bytes())?,
                format!("http://localhost{path}"),
            )
            .json(&body)
            .send()
            .await?;
        if response.status() == StatusCode::NO_CONTENT {
            return Ok(());
        }
        let mut detail = Vec::new();
        while detail.len() < MAX_API_ERROR
            && let Some(chunk) = response.chunk().await?
        {
            detail.extend_from_slice(&chunk);
        }
        detail.truncate(MAX_API_ERROR);
        bail!(
            "Firecracker {method} {path}: {} {}",
            response.status(),
            String::from_utf8_lossy(&detail)
        )
    }

    pub async fn guest(&self, message: Value) -> Result<Value> {
        tokio::time::timeout(GUEST_REPLY_TIMEOUT, self.ask_guest(message))
            .await
            .context("guest did not reply")?
    }

    async fn ask_guest(&self, message: Value) -> Result<Value> {
        let mut reader = BufReader::new(UnixStream::connect(self.path("vsock")).await?);
        reader
            .get_mut()
            .write_all(format!("CONNECT {INIT_PORT}\n").as_bytes())
            .await?;
        let mut line = String::new();
        reader.read_line(&mut line).await?;
        ensure!(
            line.starts_with("OK "),
            "guest port closed: {}",
            line.trim()
        );
        let mut request = serde_json::to_vec(&message)?;
        drop(message);
        request.push(b'\n');
        reader.get_mut().write_all(&request).await?;
        drop(request);
        line.clear();
        (&mut reader)
            .take(MAX_GUEST_REPLY)
            .read_line(&mut line)
            .await?;
        let reply: Value = serde_json::from_str(&line).context("guest reply")?;
        ensure!(reply["ok"] == true, "guest request failed: {reply}");
        Ok(reply)
    }

    pub fn cgroup(&self) -> PathBuf {
        cell_cgroup(&self.id)
    }

    pub async fn limit(&self, limits: &Limits) -> Result<()> {
        let cgroup = self.cgroup();
        tokio::fs::create_dir_all(&cgroup).await?;
        let memory = u64::from(limits.memory_mib) << 20;
        tokio::fs::write(cgroup.join("memory.max"), memory.to_string()).await?;
        let cpu = match limits.cpu_millis {
            Some(millis) => format!("{} 100000", millis * 100),
            None => "max 100000".into(),
        };
        tokio::fs::write(cgroup.join("cpu.max"), cpu).await?;
        tokio::fs::write(cgroup.join("cpu.weight"), limits.cpu_weight.to_string()).await?;
        Ok(())
    }

    pub async fn remove(&self) {
        if let Some(jail) = self.root.parent() {
            let _ = tokio::fs::remove_dir_all(jail).await;
        }
    }

    fn base(&self) -> &Path {
        self.root
            .ancestors()
            .nth(3)
            .expect("a jail root is <base>/firecracker/<id>/root")
    }
}

pub(super) async fn publish(from: PathBuf, to: PathBuf, mode: u32) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        let file = open_guest_file(&from)?;
        std::os::unix::fs::fchown(&file, Some(0), Some(0))?;
        file.set_permissions(PermissionsExt::from_mode(mode))?;
        Ok(std::fs::rename(from, to)?)
    })
    .await?
}

/// The VM's user owns the jail and may have left a link, a pipe or a hard link under this name.
pub(super) fn open_guest_file(path: &Path) -> io::Result<File> {
    let file = File::options()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let metadata = file.metadata()?;
    match metadata.is_file() && metadata.nlink() == 1 {
        true => Ok(file),
        false => Err(io::Error::other("not a regular file of its own")),
    }
}

fn cell_cgroup(id: &str) -> PathBuf {
    Path::new(CGROUP_ROOT).join(CGROUP_PARENT).join(id)
}

/// Lets VM cgroups use the CPU and memory controllers. `favordynmods` makes moving a process
/// into a cgroup fast: without it each VM start waited ~30 ms on the kernel's cgroup lock.
pub(super) async fn enable_cgroups() -> Result<()> {
    let remounted = tokio::process::Command::new("mount")
        .args(["-o", "remount,favordynmods", CGROUP_ROOT])
        .status()
        .await?;
    if !remounted.success() {
        tracing::warn!("cgroup2 not remounted with favordynmods; VM starts are slower");
    }
    let parent = Path::new(CGROUP_ROOT).join(CGROUP_PARENT);
    tokio::fs::create_dir_all(&parent).await?;
    tokio::fs::write(parent.join("cgroup.subtree_control"), "+cpu +memory")
        .await
        .context("enable VM cgroup controllers")
}

/// A cell's namespace outlives its VMs, and would hand the next one the packets of connections
/// the last one left.
pub(super) async fn forget_connections(cell: u32) {
    let flushed = Command::new("ip")
        .args(["netns", "exec", &format!("fc{cell}"), "conntrack", "-F"])
        .stdin(std::process::Stdio::null())
        .output()
        .await;
    if !flushed.as_ref().is_ok_and(|output| output.status.success()) {
        tracing::warn!(event = "firecracker_connections_not_forgotten", cell,
            result = ?flushed.map(|output| String::from_utf8_lossy(&output.stderr).into_owned()));
    }
}

pub(super) async fn kill_vms() -> Result<()> {
    let mut cgroups = tokio::fs::read_dir(Path::new(CGROUP_ROOT).join(CGROUP_PARENT)).await?;
    while let Some(cgroup) = cgroups.next_entry().await? {
        if cgroup.file_type().await?.is_dir() {
            tokio::fs::write(cgroup.path().join("cgroup.kill"), "1").await?;
        }
    }
    Ok(())
}

/// Creates the cells' cgroups ahead of their first VM, many at once: each costs the kernel tens
/// of milliseconds.
pub(super) async fn create_cell_cgroups(cells: Vec<u32>) {
    use futures_util::StreamExt;
    futures_util::stream::iter(cells)
        .for_each_concurrent(32, |cell| async move {
            let cgroup = cell_cgroup(&super::vms::jail_id(cell));
            if let Err(error) = tokio::fs::create_dir_all(&cgroup).await {
                tracing::warn!(error = %format!("{error:#}"), cell, "cell cgroup not created");
            }
        })
        .await;
}

/// The socket file appears before Firecracker listens on it, and an early request is refused.
pub(super) async fn until_accepting(socket: &Path, child: &mut Child) -> Result<()> {
    let started = Instant::now();
    let mut pause = Duration::from_millis(1);
    while UnixStream::connect(socket).await.is_err() {
        if let Some(status) = child.try_wait()? {
            bail!("Firecracker exited with {status} before its API was up");
        }
        ensure!(
            started.elapsed() < API_WAIT,
            "Firecracker API did not accept connections"
        );
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(Duration::from_millis(20));
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/jail.rs"]
mod tests;
