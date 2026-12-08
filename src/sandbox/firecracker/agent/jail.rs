//! One Firecracker process under the jailer: its chroot, cgroup and network namespace, its API
//! socket and the guest init's vsock port.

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
use serde_json::Value;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
    process::{Child, Command},
};

use super::config::Images;

/// The parent cgroup of every VM, outside the agent pod's, so the kubelet never counts VM memory
/// against the agent.
pub(super) const CGROUP_PARENT: &str = "firecracker";
const CGROUP_ROOT: &str = "/sys/fs/cgroup";
/// The VMs' share of a busy node against its pods, which hold the agent's own memory loading. At
/// the default of 100 a burst of starting VMs waits behind that loading: 200 wakes at once had a
/// median of 370 ms and a 99th percentile of 1.3 s, against 190 ms and 330 ms at this weight.
const VM_CPU_WEIGHT: u32 = 2000;
const FIRST_UID: u32 = 100_000;
/// The port the guest's init answers on.
const INIT_PORT: u32 = 9000;
const MAX_GUEST_REPLY: u64 = 64 << 10;
/// A `read` reply carries one file of a deployment's code.
const MAX_CODE_REPLY: u64 = 64 << 20;
const GUEST_REPLY_TIMEOUT: Duration = Duration::from_secs(120);
/// The port the guest's init streams the host's log lines to.
pub(super) const LOG_PORT: u32 = 9001;

#[derive(Clone)]
pub(super) struct Jail {
    pub id: String,
    /// The chroot: every path the VM opens is relative to it.
    pub root: PathBuf,
    uid: u32,
}

/// CPU and memory caps of the VM's process, beside the guest's own, and its share of a busy node.
pub(super) struct Limits {
    pub cpu_weight: u32,
    pub cpu_millis: Option<u32>,
    pub memory_mib: u32,
}

/// The least `cpu.weight`: a VM that builds a snapshot, or waits for an actor, yields the CPU to
/// actors' VMs.
pub(super) const IDLE_CPU_WEIGHT: u32 = 1;
const MAX_CPU_WEIGHT: u32 = 10_000;

/// A VM's share of a busy node's CPU against the other VMs: one weight per milli its actor
/// requests, so equal requests get equal shares and one of 1000m four times one of 250m.
pub(super) fn cpu_weight(request_millis: u32) -> u32 {
    request_millis.clamp(IDLE_CPU_WEIGHT, MAX_CPU_WEIGHT)
}

impl Jail {
    /// The jail's paths, before anything exists on disk.
    pub fn placeholder(base: &Path, id: &str, slot: u32) -> Self {
        Self {
            id: id.into(),
            root: base.join("firecracker").join(id).join("root"),
            uid: FIRST_UID + slot,
        }
    }

    pub async fn create(base: &Path, id: &str, slot: u32) -> Result<Self> {
        let jail = Self::placeholder(base, id, slot);
        if tokio::fs::try_exists(&jail.root).await? {
            tokio::fs::remove_dir_all(&jail.root).await?;
        }
        tokio::fs::create_dir_all(jail.root.join("run")).await?;
        // Firecracker, running as the VM's user, creates its API and vsock sockets here.
        for directory in [jail.root.join("run"), jail.root.clone()] {
            std::os::unix::fs::chown(&directory, Some(jail.uid), Some(jail.uid))?;
        }
        Ok(jail)
    }

    /// Hard-links a shared, read-only file into the chroot.
    pub async fn link(&self, from: &Path, name: &str) -> Result<()> {
        tokio::fs::hard_link(from, self.root.join(name))
            .await
            .with_context(|| format!("link {} into jail {}", from.display(), self.id))
    }

    /// Moves a file the VM writes into the chroot and hands it to the VM's user. Copies of the
    /// read-only images keep their mode, so it is set here.
    pub async fn adopt(&self, from: &Path, name: &str) -> Result<()> {
        hand_over(from.to_owned(), self.root.join(name), self.uid, 0o600).await
    }

    /// Leaves the jail's directory to the agent alone, for a VM whose files others on the node
    /// must not read. The VM's process sees only the chroot below it.
    pub async fn seclude(&self) -> Result<()> {
        let directory = self.root.parent().context("a jail root has a parent")?;
        tokio::fs::set_permissions(directory, PermissionsExt::from_mode(0o700)).await?;
        Ok(())
    }

    pub fn path(&self, name: &str) -> PathBuf {
        self.root.join(name)
    }

    /// A path beside the chroot, where the agent alone writes.
    pub fn beside(&self, name: &str) -> PathBuf {
        self.root.with_file_name(name)
    }

    /// Hands a socket the agent bound in the chroot to the VM's user. That user owns the
    /// directory and could have put a link, or another name of an image the node's VMs share,
    /// under the socket's: only a socket is handed over, and by the file itself.
    #[cfg(target_os = "linux")]
    pub fn give(&self, name: &str) -> Result<()> {
        use nix::{
            fcntl::AtFlags,
            unistd::{Gid, Uid, fchownat},
        };
        let socket = open_socket(&self.root, name)?;
        let (user, group) = (Uid::from_raw(self.uid), Gid::from_raw(self.uid));
        fchownat(&socket, "", Some(user), Some(group), AtFlags::AT_EMPTY_PATH)?;
        Ok(())
    }

    #[cfg(not(target_os = "linux"))]
    pub fn give(&self, name: &str) -> Result<()> {
        std::os::unix::fs::lchown(self.path(name), Some(self.uid), Some(self.uid))?;
        Ok(())
    }

    /// Connects to a socket Firecracker made in the chroot. The VM's user could have left a link
    /// to another VM's socket anywhere in `path`, so no link is followed.
    #[cfg(target_os = "linux")]
    async fn connect(&self, path: &str) -> io::Result<UnixStream> {
        use std::os::fd::AsRawFd;
        let socket = open_socket(&self.root, path)?;
        UnixStream::connect(format!("/proc/self/fd/{}", socket.as_raw_fd())).await
    }

    #[cfg(not(target_os = "linux"))]
    async fn connect(&self, path: &str) -> io::Result<UnixStream> {
        UnixStream::connect(self.path(path)).await
    }

    /// Starts Firecracker in the jail, in network namespace `fc<slot>`, and waits for its API.
    pub async fn spawn(&self, images: &Images, slot: u32, limits: &Limits) -> Result<Child> {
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
            .args(["--netns", &format!("/var/run/netns/fc{slot}")])
            // With cgroup v2 and no --cgroup flag, the jailer creates no cgroup: it moves the
            // process into the slot's, which is reused because creating one took ~50 ms.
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
        let socket = self.path("run/firecracker.socket");
        let started = Instant::now();
        while !tokio::fs::try_exists(&socket).await? {
            if let Some(status) = child.try_wait()? {
                bail!("Firecracker exited with {status} before its API was up");
            }
            ensure!(
                started.elapsed() < Duration::from_secs(10),
                "Firecracker API socket missing"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        Ok(child)
    }

    /// One request on the Firecracker API.
    pub async fn api(&self, method: &str, path: &str, body: Value) -> Result<()> {
        let mut stream = self.connect("run/firecracker.socket").await?;
        let body = body.to_string();
        stream
            .write_all(
                format!(
                    "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await?;
        let mut reader = BufReader::new(stream);
        let mut status = String::new();
        reader.read_line(&mut status).await?;
        if status.split_whitespace().nth(1) == Some("204") {
            return Ok(());
        }
        let mut length = 0;
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).await?;
            let line = line.trim().to_ascii_lowercase();
            if line.is_empty() {
                break;
            }
            if let Some(value) = line.strip_prefix("content-length:") {
                length = value.trim().parse().unwrap_or(0);
            }
        }
        let mut detail = vec![0; length.min(8192)];
        reader.read_exact(&mut detail).await?;
        bail!(
            "Firecracker {method} {path}: {} {}",
            status.trim(),
            String::from_utf8_lossy(&detail)
        )
    }

    /// One request to the guest's init. The guest is not trusted with the agent's memory or time.
    pub async fn guest(&self, message: Value) -> Result<Value> {
        tokio::time::timeout(GUEST_REPLY_TIMEOUT, self.ask_guest(message))
            .await
            .context("guest did not reply")?
    }

    async fn ask_guest(&self, message: Value) -> Result<Value> {
        let stream = self.connect("vsock").await?;
        let mut reader = BufReader::new(stream).take(reply_cap(&message));
        reader
            .get_mut()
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
        reader
            .get_mut()
            .get_mut()
            .write_all(format!("{message}\n").as_bytes())
            .await?;
        line.clear();
        reader.read_line(&mut line).await?;
        ensure!(line.ends_with('\n'), "guest reply cut off or over its cap");
        let reply: Value = serde_json::from_str(&line).context("guest reply")?;
        ensure!(reply["ok"] == true, "guest request failed: {reply}");
        Ok(reply)
    }

    /// The cgroup of the VM's slot under [`CGROUP_PARENT`], which every VM of the slot reuses.
    pub fn cgroup(&self) -> PathBuf {
        slot_cgroup(&self.id)
    }

    /// Caps the slot's cgroup to this VM's size and weighs its CPU share.
    pub async fn limit(&self, limits: &Limits) -> Result<()> {
        let cgroup = self.cgroup();
        tokio::fs::create_dir_all(&cgroup).await?;
        let memory = u64::from(limits.memory_mib) << 20;
        tokio::fs::write(cgroup.join("memory.max"), memory.to_string()).await?;
        tokio::fs::write(cgroup.join("cpu.max"), cpu_max(limits.cpu_millis)).await?;
        tokio::fs::write(cgroup.join("cpu.weight"), limits.cpu_weight.to_string()).await?;
        Ok(())
    }

    /// Deletes the chroot once the VM's process is gone; the slot keeps its cgroup.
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

/// The cgroup's `cpu.max`: `millis` of CPU time in each 100 ms period, across all the process's
/// threads, vCPUs and Firecracker's own.
pub(super) fn cpu_max(millis: Option<u32>) -> String {
    match millis {
        Some(millis) => format!("{} 100000", millis * 100),
        None => "max 100000".into(),
    }
}

/// How much of the agent's memory a reply to `message` may take.
fn reply_cap(message: &Value) -> u64 {
    match message["op"].as_str() {
        Some("read") => MAX_CODE_REPLY,
        _ => MAX_GUEST_REPLY,
    }
}

/// Moves the file at `from`, a path the agent alone writes, to `to` as `owner`'s, with `mode`.
/// Both are set on the opened file, never by a name the VM's user could have pointed elsewhere.
async fn hand_over(from: PathBuf, to: PathBuf, owner: u32, mode: u32) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        let file = open_guest_file(&from).with_context(|| format!("open {}", from.display()))?;
        std::os::unix::fs::fchown(&file, Some(owner), Some(owner))?;
        file.set_permissions(PermissionsExt::from_mode(mode))?;
        Ok(std::fs::rename(from, to)?)
    })
    .await?
}

/// Opens a file a VM could have written. The VM's user owns its jail's directory and could have
/// left a link, a pipe or a directory under the name, or a second name of an image it shares
/// with other VMs: all are refused.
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

/// Opens the socket at `path` below the chroot `root`, following no link in `path`, as a
/// descriptor that names the file and reads nothing.
#[cfg(target_os = "linux")]
fn open_socket(root: &Path, path: &str) -> io::Result<File> {
    use nix::{
        fcntl::{OFlag, OpenHow, ResolveFlag, open, openat2},
        sys::stat::Mode,
    };
    use std::os::unix::fs::FileTypeExt;
    let named = OFlag::O_PATH | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
    let root = open(root, named | OFlag::O_DIRECTORY, Mode::empty())?;
    let beneath = ResolveFlag::RESOLVE_BENEATH | ResolveFlag::RESOLVE_NO_SYMLINKS;
    let how = OpenHow::new().flags(named).resolve(beneath);
    let socket = File::from(openat2(&root, path, how)?);
    match socket.metadata()?.file_type().is_socket() {
        true => Ok(socket),
        false => Err(io::Error::other("not a socket")),
    }
}

fn slot_cgroup(id: &str) -> PathBuf {
    Path::new(CGROUP_ROOT).join(CGROUP_PARENT).join(id)
}

/// Lets VM cgroups use the CPU and memory controllers. `favordynmods` makes moving a process
/// into a cgroup fast: without it each VM start waited ~30 ms on the kernel's cgroup lock.
pub(super) async fn enable_cgroups(numa_pin: bool) -> Result<()> {
    let remounted = tokio::process::Command::new("mount")
        .args(["-o", "remount,favordynmods", CGROUP_ROOT])
        .status()
        .await?;
    if !remounted.success() {
        tracing::warn!("cgroup2 not remounted with favordynmods; VM starts are slower");
    }
    let parent = Path::new(CGROUP_ROOT).join(CGROUP_PARENT);
    tokio::fs::create_dir_all(&parent).await?;
    if numa_pin {
        tokio::fs::write(
            Path::new(CGROUP_ROOT).join("cgroup.subtree_control"),
            "+cpuset",
        )
        .await
        .context("enable the cpuset controller")?;
    }
    let controllers = if numa_pin {
        "+cpu +memory +cpuset"
    } else {
        "+cpu +memory"
    };
    tokio::fs::write(parent.join("cgroup.subtree_control"), controllers)
        .await
        .context("enable VM cgroup controllers")?;
    tokio::fs::write(parent.join("cpu.weight"), VM_CPU_WEIGHT.to_string())
        .await
        .context("weight the VMs' CPU share")
}

/// Kills every process in the VMs' cgroups.
pub(super) async fn kill_vms() -> Result<()> {
    let mut cgroups = tokio::fs::read_dir(Path::new(CGROUP_ROOT).join(CGROUP_PARENT)).await?;
    while let Some(cgroup) = cgroups.next_entry().await? {
        if cgroup.file_type().await?.is_dir() {
            tokio::fs::write(cgroup.path().join("cgroup.kill"), "1").await?;
        }
    }
    Ok(())
}

/// Forgets the connections the slot's network namespace tracked for the VM that left it. The
/// namespace outlives its VMs and rewrites every packet for the guest by what it tracked, so
/// without them the slot's next VM gets none of the last one's packets.
pub(super) async fn forget_connections(slot: u32) -> Result<()> {
    let flushed = Command::new("ip")
        .args(["netns", "exec", &format!("fc{slot}"), "conntrack", "-F"])
        .stdin(Stdio::null())
        .output()
        .await
        .context("run conntrack")?;
    ensure!(
        flushed.status.success(),
        "conntrack failed: {}",
        String::from_utf8_lossy(&flushed.stderr).trim()
    );
    Ok(())
}

/// Creates the slots' cgroups ahead of their first VM, many at once: each costs the kernel tens
/// of milliseconds.
pub(super) async fn create_slot_cgroups(slots: Vec<u32>, numa_pin: bool) {
    use futures_util::StreamExt;
    let nodes = match numa_pin {
        true => numa_nodes().await,
        false => Vec::new(),
    };
    let nodes = &nodes;
    futures_util::stream::iter(slots)
        .for_each_concurrent(32, |slot| async move {
            let cgroup = slot_cgroup(&super::vms::jail_id(slot));
            let created = async {
                tokio::fs::create_dir_all(&cgroup).await?;
                if let Some((node, cpus)) = nodes.get(slot as usize % nodes.len().max(1)) {
                    tokio::fs::write(cgroup.join("cpuset.cpus"), cpus).await?;
                    tokio::fs::write(cgroup.join("cpuset.mems"), node).await?;
                }
                anyhow::Ok(())
            };
            if let Err(error) = created.await {
                tracing::warn!(error = %format!("{error:#}"), slot, "slot cgroup not created");
            }
        })
        .await;
}

/// The host's NUMA nodes with their CPU lists, as `(node, cpulist)`.
async fn numa_nodes() -> Vec<(String, String)> {
    let mut nodes = Vec::new();
    let Ok(mut entries) = tokio::fs::read_dir("/sys/devices/system/node").await else {
        return nodes;
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some(node) = name
            .strip_prefix("node")
            .filter(|n| n.parse::<u32>().is_ok())
        else {
            continue;
        };
        if let Ok(cpus) = tokio::fs::read_to_string(entry.path().join("cpulist")).await {
            nodes.push((node.to_owned(), cpus.trim().to_owned()));
        }
    }
    nodes.sort();
    tracing::info!(nodes = nodes.len(), "pinning VM slots to NUMA nodes");
    nodes
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/jail.rs"]
mod tests;
