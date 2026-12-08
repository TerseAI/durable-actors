//! PID 1 of a Firecracker guest. It starts the Rust host as a spare, streams the host's logs to the
//! node over vsock and answers the node's agent on vsock 9000. The host runs as one user and
//! starts its executor as another, so the actor's code can write to `/tmp` and the VM's scratch
//! disk at `/scratch`, and nowhere on the actor's disk. Init moves the host's executor, once
//! warm, into a memory cgroup that it caps at the actor's limit. The VM is snapshotted with the
//! spare parked at its resume gate; each VM restored from the snapshot is resumed with its own
//! clock, entropy and token. When the host goes idle it exits, and init unmounts the actor's disk
//! and powers the VM off.
//!
//! The kernel configures the guest's address and route from its `ip=` argument; init only mounts,
//! starts the host and relays.

use std::{
    collections::HashMap,
    fs::{self, File},
    io::{BufRead, BufReader, Read, Write},
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::fs::{OpenOptionsExt, PermissionsExt},
    },
    process::{Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use nix::{
    errno::Errno,
    libc,
    mount::{MsFlags, mount, umount},
    sys::{
        inotify::{AddWatchFlags, InitFlags, Inotify},
        reboot::{RebootMode, reboot},
        signal::{Signal, kill},
        socket::{
            AddressFamily, Backlog, SockFlag, SockType, VsockAddr, accept4, bind, connect, listen,
            socket,
        },
        time::TimeSpec,
        wait::{WaitStatus, waitpid},
    },
    time::{ClockId, clock_settime},
    unistd::{Gid, Pid, Uid, chown},
};
use serde_json::{Value, json};

const UID: u32 = 10000;
/// The executor's user: it owns its home in `/tmp` and nothing else.
const EXECUTOR_UID: u32 = 10001;
const READY: &str = "/tmp/spare-ready";
const RESUME: &str = "/tmp/spare-resume";
const PREPARE: &str = "/tmp/spare-prepare";
/// Written once the actor's disk is mounted, which init does after handing over the token.
const SLOT_MOUNTED: &str = "/tmp/slot-mounted";
/// Init and the host run in `vm/host`, where the executor starts. Once warm it runs in `vm/actor`,
/// which holds the actor's memory limit.
const CGROUPS: &str = "/sys/fs/cgroup";
const VM_CGROUP: &str = "/sys/fs/cgroup/vm";
const HOST_CGROUP: &str = "/sys/fs/cgroup/vm/host";
const ACTOR_CGROUP: &str = "/sys/fs/cgroup/vm/actor";
/// The VM's drives after its root filesystem, in the order its template attaches them.
const SLOT_DISK: &str = "/dev/vdb";
const CODE_DISK: &str = "/dev/vdc";
const SCRATCH_DISK: &str = "/dev/vdd";
const SCRATCH: &str = "/scratch";
const HOST_CID: u32 = 2;
const INIT_PORT: u32 = 9000;
const LOG_PORT: u32 = 9001;
const MTU: i32 = 1460;
const OPEN_FILES: u64 = 65_536;
const BLKFLSBUF: libc::c_ulong = 0x1261;
const RNDADDENTROPY: libc::c_ulong = 0x4008_5203;
const RNDRESEEDCRNG: libc::c_ulong = 0x5207;

pub fn run() -> Result<()> {
    mount_filesystems()?;
    open_missing_stdio();
    allow_open_files()?;
    create_cgroups()?;
    let options = boot_options(&fs::read_to_string("/proc/cmdline")?);
    let dns = options.get("fc_dns").context("fc_dns missing")?;
    // The metadata server at times drops one of the two answers glibc asks for at once, and the
    // default waits five seconds before asking again.
    fs::write(
        "/tmp/resolv.conf",
        format!("nameserver {dns}\noptions single-request timeout:1 attempts:3\n"),
    )?;
    fs::create_dir_all("/tmp/home")?;
    give("/tmp/home", EXECUTOR_UID)?;
    set_mtu("eth0", MTU)?;
    let (output, host) = start_host(&options)?;
    thread::spawn(move || reap(host));
    thread::spawn(move || forward_logs(output));
    while read_state().as_deref() != Some("parked") {
        thread::sleep(Duration::from_millis(5));
    }
    admit_executor(host)?;
    serve_agent(host)
}

/// Without a console the kernel starts init with no standard streams; point them at /dev/null so
/// nothing writes into a descriptor that a later file or socket takes.
fn open_missing_stdio() {
    for fd in 0..3 {
        if unsafe { libc::fcntl(fd, libc::F_GETFD) } == -1
            && let Ok(null) = File::options().read(true).write(true).open("/dev/null")
        {
            let null = std::os::fd::IntoRawFd::into_raw_fd(null);
            if null != fd {
                unsafe { libc::dup2(null, fd) };
            }
        }
    }
}

/// A restore holds a file for each stretch of history it stages, and a long history has more
/// than the 1,024 the kernel lets init and everything it starts open.
fn allow_open_files() -> Result<()> {
    use nix::sys::resource::{Resource, setrlimit};
    setrlimit(Resource::RLIMIT_NOFILE, OPEN_FILES, OPEN_FILES).context("raise the open file limit")
}

fn mount_filesystems() -> Result<()> {
    for (source, target, kind, data) in filesystems() {
        match mount(
            Some(source),
            target,
            Some(kind),
            MsFlags::empty(),
            data.as_deref(),
        ) {
            Ok(()) | Err(Errno::EBUSY) => {}
            Err(error) => return Err(error).with_context(|| format!("mount {target}")),
        }
    }
    Ok(())
}

type Filesystem = (&'static str, &'static str, &'static str, Option<String>);

/// /tmp lives in memory, like gVisor's overlay, so a restored VM needs no disk of its own but the
/// actor's database. It is all the executor can write to, and what it writes there counts against
/// the actor's memory limit. The host alone writes to `/customer` and `/run`.
pub(crate) fn filesystems() -> [Filesystem; 7] {
    let host = |size: &str| Some(format!("mode=0755,uid={UID},gid={UID},size={size}"));
    [
        ("proc", "/proc", "proc", None),
        ("sysfs", "/sys", "sysfs", None),
        ("devtmpfs", "/dev", "devtmpfs", None),
        ("cgroup2", CGROUPS, "cgroup2", None),
        ("tmpfs", "/tmp", "tmpfs", Some("mode=1777,size=50%".into())),
        ("tmpfs", "/customer", "tmpfs", host("50%")),
        ("tmpfs", "/run", "tmpfs", host("16m")),
    ]
}

/// Puts what the executor allocates for the actor, and nothing else, under the actor's limit. Root
/// keeps the limit, every member list and the directories, so only init moves a process: the warm
/// executor into `vm/actor`, in [`admit_executor`]. Nothing the actor runs can leave it, raise its
/// limit or bring the host or init under it. Init joins `vm/host`, where the host it starts stays
/// and keeps the charge for what the executor held before it moved.
fn create_cgroups() -> Result<()> {
    let enable_memory = |cgroup: &str| {
        fs::write(format!("{cgroup}/cgroup.subtree_control"), "+memory")
            .with_context(|| format!("enable the memory controller below {cgroup}"))
    };
    enable_memory(CGROUPS)?;
    for cgroup in [VM_CGROUP, HOST_CGROUP, ACTOR_CGROUP] {
        fs::create_dir(cgroup).with_context(|| format!("create {cgroup}"))?;
    }
    enable_memory(VM_CGROUP)?;
    fs::write(format!("{ACTOR_CGROUP}/memory.swap.max"), "0").context("forbid swap")?;
    fs::write(format!("{ACTOR_CGROUP}/memory.oom.group"), "1").context("group memory kills")?;
    fs::write(format!("{HOST_CGROUP}/cgroup.procs"), "0").context("join the host cgroup")
}

pub(crate) fn boot_options(cmdline: &str) -> HashMap<String, String> {
    cmdline
        .split_whitespace()
        .filter_map(|argument| argument.split_once('='))
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect()
}

fn set_mtu(interface: &str, mtu: i32) -> Result<()> {
    let probe = socket(
        AddressFamily::Inet,
        SockType::Datagram,
        SockFlag::SOCK_CLOEXEC,
        None,
    )?;
    let mut request: libc::ifreq = unsafe { std::mem::zeroed() };
    for (slot, byte) in request.ifr_name.iter_mut().zip(interface.bytes()) {
        *slot = byte as libc::c_char;
    }
    request.ifr_ifru.ifru_mtu = mtu;
    Errno::result(unsafe { libc::ioctl(probe.as_raw_fd(), libc::SIOCSIFMTU as _, &request) })
        .with_context(|| format!("set the MTU of {interface}"))?;
    Ok(())
}

/// The host runs as the actor's user, its output on a pipe init relays to the node. It starts its
/// executor as [`EXECUTOR_UID`].
fn start_host(options: &HashMap<String, String>) -> Result<(impl Read + Send + 'static, Pid)> {
    let control_plane = options.get("fc_cp").context("fc_cp missing")?;
    let executor_uid = EXECUTOR_UID.to_string();
    let mut environment = vec![
        ("PATH", "/usr/local/bin:/usr/bin:/bin"),
        ("HOME", "/tmp/home"),
        ("DURABLE_ACTORS_PROCESS_ROLE", "spare"),
        ("DURABLE_ACTORS_CONTROL_PLANE_URL", control_plane.as_str()),
        ("DURABLE_ACTORS_SPARE_RESUME_FILE", RESUME),
        ("DURABLE_ACTORS_SPARE_PREPARE_FILE", PREPARE),
        ("DURABLE_ACTORS_SPARE_READY_FILE", READY),
        ("DURABLE_ACTORS_GUEST_SLOT_MOUNTED", SLOT_MOUNTED),
        ("DURABLE_ACTORS_EXECUTOR_SOCKET", "/tmp/executor.sock"),
        ("DURABLE_ACTORS_EXECUTOR_CGROUP", ACTOR_CGROUP),
        ("DURABLE_ACTORS_EXECUTOR_UID", executor_uid.as_str()),
        ("DURABLE_ACTORS_EXECUTOR_RUNTIME", "typescript"),
        ("DURABLE_ACTORS_BUN", "/usr/local/bin/bun"),
        (
            "DURABLE_ACTORS_SDK_HOST",
            "/node_modules/durable-actors/host.js",
        ),
        (
            "DURABLE_ACTORS_EXECUTOR_WARMUP",
            "/node_modules/durable-actors/warmup/actors.mjs",
        ),
        ("DURABLE_ACTORS_GUEST_SLOT", "/slot"),
        ("DURABLE_ACTORS_SQLITE_SLOT_DIR", "/slot/active"),
        ("DURABLE_ACTORS_NODE_CACHE_URL", "http://127.0.0.1:7103/"),
        ("RUST_LOG", "warn,durable_actors=info"),
    ];
    if let Some(endpoint) = options.get("fc_otlp") {
        environment.push(("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint.as_str()));
    }
    if let Some(cache) = options.get("fc_code_cache") {
        environment.push(("DURABLE_ACTORS_CODE_CACHE_URL", cache.as_str()));
    }
    let (output, input) = std::io::pipe()?;
    let mut host = Command::new(std::env::current_exe()?);
    host.env_clear()
        .envs(environment)
        .current_dir("/tmp/home")
        .stdin(Stdio::null())
        .stdout(input.try_clone()?)
        .stderr(input);
    crate::host::executor_user::run_host_as(&mut host, UID);
    let host = host.spawn().context("start the host")?;
    Ok((output, Pid::from_raw(i32::try_from(host.id())?)))
}

/// Reaps every orphan, and powers off when the host exits.
fn reap(host: Pid) {
    loop {
        match waitpid(None::<Pid>, None) {
            Ok(WaitStatus::Exited(pid, code)) if pid == host => stop(code),
            Ok(WaitStatus::Signaled(pid, signal, _)) if pid == host => stop(-(signal as i32)),
            Ok(_) | Err(Errno::EINTR) => {}
            Err(_) => thread::sleep(Duration::from_secs(1)),
        }
    }
}

/// The host is done or failed: unmount the actor's disk so the node can park it, say why in the
/// exit line the agent reads from the console, and power off.
fn stop(code: i32) -> ! {
    let mut reason = exit_reason(code, oom_killed());
    nix::unistd::sync();
    if umount("/slot").is_ok() {
        reason.push_str(" unmounted");
    }
    // The serial console may be off in production, so the agent also hears it over vsock.
    let line = format!("FC_EXIT {reason}\n");
    let _ = std::io::stdout().write_all(line.as_bytes());
    let _ = std::io::stdout().flush();
    if let Ok(mut node) = connect_node(LOG_PORT) {
        let _ = node.write_all(line.as_bytes());
    }
    let _ = reboot(RebootMode::RB_AUTOBOOT);
    std::process::exit(1)
}

pub(crate) fn exit_reason(code: i32, oom_killed: bool) -> String {
    match (oom_killed, code) {
        (true, _) => "out_of_memory".into(),
        (false, 0) => "idle".into(),
        (false, code) => format!("failed:{code}"),
    }
}

/// Whether the kernel killed the executor for memory: its cgroup counts no other process.
fn oom_killed() -> bool {
    fs::read_to_string(format!("{ACTOR_CGROUP}/memory.events"))
        .is_ok_and(|events| memory_kills(&events) > 0)
}

pub(crate) fn memory_kills(events: &str) -> u64 {
    events
        .lines()
        .find_map(|line| line.strip_prefix("oom_kill "))
        .and_then(|count| count.trim().parse().ok())
        .unwrap_or(0)
}

/// Sends the host's log lines to the node. A restore breaks the connection, so it reconnects and
/// keeps the latest lines while it can't.
fn forward_logs(output: impl Read + Send + 'static) {
    let (lines, pending) = mpsc::sync_channel::<Vec<u8>>(10_000);
    thread::spawn(move || {
        let mut output = BufReader::new(output);
        loop {
            let mut line = Vec::new();
            match output.read_until(b'\n', &mut line) {
                Ok(0) | Err(_) => return,
                Ok(_) => {
                    let _ = lines.try_send(line);
                }
            }
        }
    });
    let mut connection: Option<File> = None;
    for line in pending {
        loop {
            if connection.is_none() {
                connection = connect_node(LOG_PORT).ok();
            }
            match connection
                .as_mut()
                .map(|connection| connection.write_all(&line))
            {
                Some(Ok(())) => break,
                _ => {
                    connection = None;
                    thread::sleep(Duration::from_millis(50));
                }
            }
        }
    }
}

/// One watch for init's lifetime: closing an inotify waits ~18 ms on a kernel grace period.
fn ready_file_changes() -> Result<&'static Inotify> {
    static CHANGES: std::sync::OnceLock<Inotify> = std::sync::OnceLock::new();
    if let Some(changes) = CHANGES.get() {
        return Ok(changes);
    }
    let changes = Inotify::init(InitFlags::IN_CLOEXEC)?;
    changes.add_watch(
        "/tmp",
        AddWatchFlags::IN_MOVED_TO | AddWatchFlags::IN_CLOSE_WRITE,
    )?;
    Ok(CHANGES.get_or_init(|| changes))
}

fn connect_node(port: u32) -> Result<File> {
    let connection = socket(
        AddressFamily::Vsock,
        SockType::Stream,
        SockFlag::SOCK_CLOEXEC,
        None,
    )?;
    connect(connection.as_raw_fd(), &VsockAddr::new(HOST_CID, port))?;
    Ok(File::from(connection))
}

/// Moves the executor into `vm/actor` once the host has parked, so every snapshot is taken with it
/// there: its warm start stays charged to `vm/host`, and the code it is handed later counts
/// against the actor's limit. The parked host has started nothing else, so the executor is
/// whatever shares `vm/host` with init and the host.
fn admit_executor(host: Pid) -> Result<()> {
    let members = fs::read_to_string(format!("{HOST_CGROUP}/cgroup.procs"))
        .context("list the host cgroup")?;
    let executor = executor_processes(&members, &[Pid::this(), host]);
    ensure!(!executor.is_empty(), "the parked host has no executor");
    for process in executor {
        fs::write(format!("{ACTOR_CGROUP}/cgroup.procs"), process.to_string())
            .context("move the executor into the actor's cgroup")?;
    }
    Ok(())
}

/// The processes of a cgroup's `members` list other than `kept`.
pub(crate) fn executor_processes(members: &str, kept: &[Pid]) -> Vec<Pid> {
    members
        .lines()
        .filter_map(|process| process.trim().parse::<i32>().ok())
        .map(Pid::from_raw)
        .filter(|process| !kept.contains(process))
        .collect()
}

fn serve_agent(host: Pid) -> Result<()> {
    let listener = socket(
        AddressFamily::Vsock,
        SockType::Stream,
        SockFlag::SOCK_CLOEXEC,
        None,
    )?;
    bind(
        listener.as_raw_fd(),
        &VsockAddr::new(libc::VMADDR_CID_ANY, INIT_PORT),
    )?;
    listen(&listener, Backlog::new(16)?)?;
    loop {
        let accepted = accept4(listener.as_raw_fd(), SockFlag::SOCK_CLOEXEC)?;
        let connection = unsafe { File::from_raw_fd(accepted) };
        thread::spawn(move || serve(connection, host));
    }
}

fn serve(mut connection: File, host: Pid) {
    let mut line = String::new();
    let reply = BufReader::new(&connection)
        .read_line(&mut line)
        .map_err(anyhow::Error::from)
        .and_then(|_| handle(&line, host));
    let reply = match reply {
        Ok(mut reply) => {
            reply["ok"] = true.into();
            reply
        }
        Err(error) => json!({"ok": false, "error": format!("{error:#}")}),
    };
    let _ = connection.write_all(format!("{reply}\n").as_bytes());
}

fn handle(line: &str, host: Pid) -> Result<Value> {
    let request: Value = serde_json::from_str(line)?;
    match request["op"].as_str() {
        Some("resume") => resume(&request),
        Some("prepare") => prepare(&request),
        Some("read") => read_code(&request),
        Some("clock") => {
            set_clock(&request)?;
            Ok(json!({}))
        }
        Some("usage") => usage(),
        Some("stop") => {
            // The host seals its actor and exits as when idle; `reap` then unmounts and powers off.
            kill(host, Signal::SIGTERM).context("stop the host")?;
            Ok(json!({}))
        }
        Some("status") => Ok(json!({"ready": read_state().as_deref() == Some("ready")})),
        op => bail!("unknown op {op:?}"),
    }
}

/// Gives a restored VM its own clock, kernel randomness, source ports and memory limit, lets the
/// host go with its token and the project's secrets, then mounts the actor's disk and the scratch
/// disk while the host connects. Replies once the
/// host is ready, with the guest's clock so the agent can correct what this request's own delay put
/// behind.
fn resume(request: &Value) -> Result<Value> {
    let started = Instant::now();
    let entropy = set_clock_and_entropy(request)?;
    randomize_ports(&entropy)?;
    let clock_ms = elapsed_ms(started);
    limit_memory(request)?;
    let limited_ms = elapsed_ms(started);
    let token = request["token"].as_str().context("token missing")?;
    let resumed = json!({"token": token, "secrets": request["secrets"]});
    hand(RESUME, &resumed.to_string(), UID)?;
    // The host looks for its code only after it has seen the slot mounted.
    if request["mount_code"] == true {
        mount_code()?;
    }
    let code_ms = elapsed_ms(started);
    mount_disks(request["mount_scratch"] == true)?;
    hand(SLOT_MOUNTED, "", UID)?;
    let mounted_ms = elapsed_ms(started);
    let timeout = request["await_s"].as_f64().context("await_s missing")?;
    await_state(&["ready"], Duration::from_secs_f64(timeout))?;
    Ok(json!({
        "clock_ms": clock_ms,
        "limit_ms": limited_ms - clock_ms,
        "code_ms": code_ms - limited_ms,
        "mount_ms": mounted_ms - code_ms,
        "ready_ms": elapsed_ms(started) - mounted_ms,
        "realtime_ns": now_ns()?,
    }))
}

/// Mounts a VM's deployment's code and has the host import it before a snapshot of the VM is
/// taken, with its own clock and randomness for whatever the code draws while it loads, under the
/// memory limit of the actor the snapshot is built for. The request's `code` names the bundle and
/// carries the project's secrets, which the host hands its executor for the import. Replies once
/// the executor imported it.
fn prepare(request: &Value) -> Result<Value> {
    set_clock_and_entropy(request)?;
    limit_memory(request)?;
    mount_code()?;
    hand(PREPARE, &request["code"].to_string(), UID)?;
    let timeout = request["await_s"].as_f64().context("await_s missing")?;
    await_state(&["prepared"], Duration::from_secs_f64(timeout))?;
    Ok(json!({}))
}

/// Caps the executor's cgroup for this VM's actor: a template serves every limit of its size.
fn limit_memory(request: &Value) -> Result<()> {
    let max = request["memory_max_bytes"]
        .as_u64()
        .context("memory_max_bytes missing")?;
    fs::write(format!("{ACTOR_CGROUP}/memory.max"), max.to_string())
        .context("limit the actor's memory")
}

/// Mounts the disk the node attached with the deployment's code, read-only, over the `/customer`
/// a VM without one installs its code in. A VM restored from a snapshot taken after this keeps
/// the mount.
fn mount_code() -> Result<()> {
    flush(CODE_DISK)?;
    mount(
        Some(CODE_DISK),
        "/customer",
        Some("squashfs"),
        MsFlags::MS_RDONLY | MsFlags::MS_NODEV | MsFlags::MS_NOSUID,
        None::<&str>,
    )
    .context("mount /customer")
}

const MAX_CODE_FILE: u64 = 32 << 20;

/// One file of the code the host installed, for the agent to check and build a disk from.
fn read_code(request: &Value) -> Result<Value> {
    use base64::{Engine, engine::general_purpose::STANDARD};
    let path = request["path"].as_str().context("path missing")?;
    crate::bundle::validate_path(path)?;
    // The actor's own code can swap these files, so no links are followed and no read is unbounded.
    let file = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(std::path::Path::new("/customer").join(path))?;
    let mut bytes = Vec::new();
    file.take(MAX_CODE_FILE + 1).read_to_end(&mut bytes)?;
    ensure!(bytes.len() as u64 <= MAX_CODE_FILE, "code file too large");
    Ok(json!({"data": STANDARD.encode(bytes)}))
}

/// What the actor holds now and held at most, as its memory limit counts it, and the CPU time the
/// guest has used.
fn usage() -> Result<Value> {
    Ok(json!({
        "memory_bytes": cgroup_bytes("memory.current")?,
        "memory_peak_bytes": cgroup_bytes("memory.peak")?,
        "cpu_usec": cpu_usec(&fs::read_to_string("/proc/stat")?),
    }))
}

fn cgroup_bytes(counter: &str) -> Result<u64> {
    let path = format!("{ACTOR_CGROUP}/{counter}");
    let bytes = fs::read_to_string(&path).with_context(|| format!("read {path}"))?;
    Ok(bytes.trim().parse()?)
}

/// CPU time the guest spent busy since it booted: `/proc/stat` counts hundredths of a second.
pub(crate) fn cpu_usec(stat: &str) -> u64 {
    const BUSY: [usize; 5] = [0, 1, 2, 5, 6];
    let ticks: Vec<u64> = stat
        .lines()
        .find_map(|line| line.strip_prefix("cpu "))
        .unwrap_or_default()
        .split_whitespace()
        .filter_map(|ticks| ticks.parse().ok())
        .collect();
    BUSY.iter()
        .filter_map(|field| ticks.get(*field))
        .sum::<u64>()
        * 10_000
}

/// A restored guest's clock stopped at its snapshot, and its random pool is the snapshot's.
fn set_clock_and_entropy(request: &Value) -> Result<Vec<u8>> {
    set_clock(request)?;
    let entropy = decode_hex(request["entropy"].as_str().context("entropy missing")?)?;
    reseed(&entropy)?;
    Ok(entropy)
}

fn set_clock(request: &Value) -> Result<()> {
    let now = request["realtime_ns"]
        .as_u64()
        .context("realtime_ns missing")?;
    clock_settime(
        ClockId::CLOCK_REALTIME,
        TimeSpec::from_duration(Duration::from_nanos(now)),
    )?;
    Ok(())
}

/// Every VM restored from one template would pick its source ports from the same state, so a new
/// VM in a slot could reuse a connection's address that the slot's previous VM left behind.
fn randomize_ports(entropy: &[u8]) -> Result<()> {
    let seed = u16::from_le_bytes([entropy[0], entropy[1]]);
    let low = local_port_floor(seed);
    fs::write(
        "/proc/sys/net/ipv4/ip_local_port_range",
        format!("{low} {}", low + 16383),
    )
    .context("set the local port range")
}

pub(crate) fn local_port_floor(seed: u16) -> u32 {
    32768 + u32::from(seed) % 16384
}

fn now_ns() -> Result<u64> {
    Ok(std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos() as u64)
}

fn elapsed_ms(since: Instant) -> f64 {
    since.elapsed().as_secs_f64() * 1000.0
}

fn reseed(entropy: &[u8]) -> Result<()> {
    let random = File::options().write(true).open("/dev/urandom")?;
    let length = i32::try_from(entropy.len())?;
    let mut pool = Vec::with_capacity(8 + entropy.len());
    pool.extend_from_slice(&(length * 8).to_ne_bytes());
    pool.extend_from_slice(&length.to_ne_bytes());
    pool.extend_from_slice(entropy);
    Errno::result(unsafe { libc::ioctl(random.as_raw_fd(), RNDADDENTROPY as _, pool.as_ptr()) })
        .context("add entropy")?;
    Errno::result(unsafe { libc::ioctl(random.as_raw_fd(), RNDRESEEDCRNG as _) })
        .context("reseed")?;
    Ok(())
}

pub(crate) fn decode_hex(hex: &str) -> Result<Vec<u8>> {
    if !hex.len().is_multiple_of(2) {
        bail!("odd-length hex");
    }
    (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).context("invalid hex"))
        .collect()
}

/// Mounts the actor's disk and, at once, the scratch disk where the VM has one. The host runs the
/// actor's code only once both are mounted. No snapshot is taken with either mounted, so each VM's
/// kernel reads them first from the disks it was given.
fn mount_disks(scratch: bool) -> Result<()> {
    thread::scope(|scope| {
        let scratch = scratch.then(|| scope.spawn(mount_scratch));
        let slot = mount_slot();
        match scratch.map(|mounting| mounting.join()) {
            Some(Err(_)) => bail!("mounting {SCRATCH} panicked"),
            Some(Ok(mounted)) => slot.and(mounted),
            None => slot,
        }
    })
}

/// Mounts the disk the node attached for the actor's database, for the host alone: whatever the
/// modes of the files on it, no other user reaches them.
fn mount_slot() -> Result<()> {
    flush(SLOT_DISK)?;
    mount(
        Some(SLOT_DISK),
        "/slot",
        Some("ext4"),
        MsFlags::MS_NOATIME,
        None::<&str>,
    )
    .context("mount /slot")?;
    fs::create_dir_all("/slot/active")?;
    give("/slot/active", UID)?;
    give("/slot", UID)?;
    fs::set_permissions("/slot", fs::Permissions::from_mode(0o700)).context("close /slot")
}

/// Mounts the VM's empty scratch disk for the executor alone, which may run what it writes there.
/// The node deletes the disk when the VM stops.
fn mount_scratch() -> Result<()> {
    flush(SCRATCH_DISK)?;
    let (flags, options) = scratch_mount();
    mount(
        Some(SCRATCH_DISK),
        SCRATCH,
        Some("ext4"),
        flags,
        Some(options),
    )
    .context("mount /scratch")?;
    let _ = fs::remove_dir(format!("{SCRATCH}/lost+found"));
    give(SCRATCH, EXECUTOR_UID)?;
    fs::set_permissions(SCRATCH, fs::Permissions::from_mode(0o700)).context("close /scratch")
}

/// `noinit_itable` keeps the kernel from zeroing the disk's inode tables behind each VM.
pub(crate) fn scratch_mount() -> (MsFlags, &'static str) {
    let flags = MsFlags::MS_NODEV | MsFlags::MS_NOSUID | MsFlags::MS_NOATIME;
    (flags, "noinit_itable")
}

/// Drops whatever the kernel cached of the disk the template had in `device`'s place.
fn flush(device: &str) -> Result<()> {
    let disk = File::open(device)?;
    Errno::result(unsafe { libc::ioctl(disk.as_raw_fd(), BLKFLSBUF as _) })
        .with_context(|| format!("flush {device}"))?;
    Ok(())
}

/// Waits for the host to write one of `states` to its ready file, woken by each write in /tmp.
/// Fails with the host's reason if it writes that it failed instead.
fn await_state(states: &[&str], timeout: Duration) -> Result<String> {
    let changes = ready_file_changes()?;
    let deadline = Instant::now() + timeout;
    loop {
        let state = read_state().unwrap_or_default();
        if states.contains(&state.as_str()) {
            return Ok(state);
        }
        if let Some(reason) = state.strip_prefix("failed: ") {
            bail!("the host failed: {reason}");
        }
        let Some(left) = deadline.checked_duration_since(Instant::now()) else {
            bail!("the host did not reach {states:?}");
        };
        let mut poll = libc::pollfd {
            fd: std::os::fd::AsRawFd::as_raw_fd(&std::os::fd::AsFd::as_fd(changes)),
            events: libc::POLLIN,
            revents: 0,
        };
        let wait = i32::try_from(left.as_millis() + 1).unwrap_or(i32::MAX);
        if unsafe { libc::poll(&mut poll, 1, wait) } > 0 {
            let _ = changes.read_events();
        }
    }
}

fn read_state() -> Option<String> {
    fs::read_to_string(READY)
        .ok()
        .map(|state| state.trim().to_owned())
}

/// Leaves `contents` at `path` for `owner` alone to read. The executor writes to /tmp too and
/// could have left a link under the name, so the file is made anew and moved into place.
pub(crate) fn hand(path: &str, contents: &str, owner: u32) -> Result<()> {
    let pending = format!("{path}.pending");
    let _ = fs::remove_file(&pending);
    let mut file = File::options()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&pending)
        .with_context(|| format!("create {pending}"))?;
    file.write_all(contents.as_bytes())?;
    std::os::unix::fs::fchown(&file, Some(owner), Some(owner))?;
    fs::rename(&pending, path).with_context(|| format!("place {path}"))
}

fn give(path: &str, uid: u32) -> Result<()> {
    chown(path, Some(Uid::from_raw(uid)), Some(Gid::from_raw(uid)))
        .with_context(|| format!("chown {path}"))
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/firecracker/guest.rs"]
mod tests;
