use std::{
    collections::HashMap,
    fs::{self, File},
    io::{BufRead, BufReader, Read, Write},
    os::{
        fd::AsRawFd,
        unix::{
            fs::{OpenOptionsExt, PermissionsExt},
            process::CommandExt,
        },
    },
    path::Path,
    process::{Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use nix::{
    errno::Errno,
    libc,
    mount::{MsFlags, mount, umount},
    sys::{
        inotify::{AddWatchFlags, InitFlags, Inotify},
        reboot::{RebootMode, reboot},
        signal::{Signal, kill},
        socket::{AddressFamily, SockFlag, SockType, socket},
        time::TimeSpec,
        wait::{WaitStatus, waitpid},
    },
    time::{ClockId, clock_settime},
    unistd::{Gid, Pid, Uid, chown},
};
use serde_json::{Value, json};
use vsock::{VMADDR_CID_ANY, VsockListener, VsockStream};

const UID: u32 = 10000;
const EXECUTOR_UID: u32 = 10001;
const READY: &str = "/tmp/spare-ready";
const RESUME: &str = "/tmp/spare-resume";
const PREPARE: &str = "/tmp/spare-prepare";
const SLOT_MOUNTED: &str = "/tmp/slot-mounted";
const CGROUPS: &str = "/sys/fs/cgroup";
const VM_CGROUP: &str = "/sys/fs/cgroup/vm";
const HOST_CGROUP: &str = "/sys/fs/cgroup/vm/host";
const ACTOR_CGROUP: &str = "/sys/fs/cgroup/vm/actor";
/// Size snapshots attach the drives in this order.
const SLOT_DISK: &str = "/dev/vdb";
const CODE_DISK: &str = "/dev/vdc";
const SCRATCH_DISK: &str = "/dev/vdd";
const HOST_CID: u32 = 2;
const INIT_PORT: u32 = 9000;
const LOG_PORT: u32 = 9001;
const MTU: i32 = 1460;
const BLKFLSBUF: libc::c_ulong = 0x1261;
const RNDADDENTROPY: libc::c_ulong = 0x4008_5203;
const RNDRESEEDCRNG: libc::c_ulong = 0x5207;
const MAX_LOG_LINE: u64 = 1 << 20;
const MAX_QUEUED_LOGS: usize = 8 << 20;
const LOG_BATCH_BYTES: usize = 64 << 10;
/// A restore holds a file open for each stretch of history it stages.
const OPEN_FILES: u64 = 65_536;

pub fn run() -> Result<()> {
    mount_filesystems()?;
    open_missing_stdio();
    protect_shared_tmp()?;
    nix::sys::resource::setrlimit(
        nix::sys::resource::Resource::RLIMIT_NOFILE,
        OPEN_FILES,
        OPEN_FILES,
    )
    .context("raise the open file limit")?;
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
    serve_sandboxd(host)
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

/// Links and files the executor leaves in `/tmp` must not redirect root's or the host's writes.
fn protect_shared_tmp() -> Result<()> {
    for (setting, value) in [
        ("protected_symlinks", "1"),
        ("protected_hardlinks", "1"),
        ("protected_regular", "2"),
    ] {
        fs::write(format!("/proc/sys/fs/{setting}"), value)
            .with_context(|| format!("set fs.{setting}"))?;
    }
    Ok(())
}

fn mount_filesystems() -> Result<()> {
    let owned = format!("mode=0755,uid={UID},gid={UID}");
    for (source, target, kind, data) in [
        ("proc", "/proc", "proc", None),
        ("sysfs", "/sys", "sysfs", None),
        ("devtmpfs", "/dev", "devtmpfs", None),
        ("cgroup2", CGROUPS, "cgroup2", None),
        ("tmpfs", "/tmp", "tmpfs", Some("mode=1777")),
        ("tmpfs", "/customer", "tmpfs", Some(owned.as_str())),
        ("tmpfs", "/run", "tmpfs", Some(owned.as_str())),
    ] {
        match mount(Some(source), target, Some(kind), MsFlags::empty(), data) {
            Ok(()) | Err(Errno::EBUSY) => {}
            Err(error) => return Err(error).with_context(|| format!("mount {target}")),
        }
    }
    Ok(())
}

/// The host's user may only move processes into `vm/actor`. Root keeps the limit, so the actor
/// can't leave the cgroup or raise it.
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
    give(&format!("{VM_CGROUP}/cgroup.procs"), UID)?;
    give(&format!("{ACTOR_CGROUP}/cgroup.procs"), UID)?;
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

fn stop(code: i32) -> ! {
    let mut reason = exit_reason(code, oom_killed());
    nix::unistd::sync();
    if umount("/slot").is_ok() {
        reason.push_str(" unmounted");
    }
    // The serial console may be off in production, so the sandboxd also hears it over vsock.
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

fn oom_killed() -> bool {
    crate::host::executor_cgroup::oom_kills(Path::new(ACTOR_CGROUP)) > 0
}

/// Customer code writes these lines, so each and the queue are capped rather than growing guest
/// memory while sandboxd is slow to read.
fn forward_logs(output: impl Read + Send + 'static) {
    let queued = Arc::new(AtomicUsize::new(0));
    let (lines, pending) = mpsc::sync_channel::<Vec<u8>>(10_000);
    let counted = queued.clone();
    thread::spawn(move || {
        let mut output = BufReader::new(output);
        loop {
            let mut line = Vec::new();
            match (&mut output)
                .take(MAX_LOG_LINE)
                .read_until(b'\n', &mut line)
            {
                Ok(0) | Err(_) => return,
                Ok(_) => queue_line(&lines, &counted, line),
            }
        }
    });
    let mut connection: Option<VsockStream> = None;
    while let Ok(mut batch) = pending.recv() {
        while batch.len() < LOG_BATCH_BYTES
            && let Ok(line) = pending.try_recv()
        {
            batch.extend_from_slice(&line);
        }
        queued.fetch_sub(batch.len(), Ordering::Relaxed);
        loop {
            if connection.is_none() {
                connection = connect_node(LOG_PORT).ok();
            }
            match connection
                .as_mut()
                .map(|connection| connection.write_all(&batch))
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

fn queue_line(lines: &mpsc::SyncSender<Vec<u8>>, queued: &AtomicUsize, mut line: Vec<u8>) {
    if !line.ends_with(b"\n") {
        line.push(b'\n');
    }
    let len = line.len();
    if queued.fetch_add(len, Ordering::Relaxed) + len > MAX_QUEUED_LOGS
        || lines.try_send(line).is_err()
    {
        queued.fetch_sub(len, Ordering::Relaxed);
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

fn connect_node(port: u32) -> Result<VsockStream> {
    Ok(VsockStream::connect_with_cid_port(HOST_CID, port)?)
}

fn serve_sandboxd(host: Pid) -> Result<()> {
    let listener = VsockListener::bind_with_cid_port(VMADDR_CID_ANY, INIT_PORT)?;
    loop {
        let (connection, _) = listener.accept()?;
        thread::spawn(move || serve(connection, host));
    }
}

fn serve(mut connection: VsockStream, host: Pid) {
    let mut line = String::new();
    let reply = match BufReader::new(&connection).read_line(&mut line) {
        Err(error) => Err(error.into()),
        Ok(_) => match op(&line) {
            Ok(op) if op == "read" => match send_code(&mut connection, &line) {
                Ok(()) => return,
                Err(error) => Err(error),
            },
            Ok(op) if op == "prepare" => prepare(line),
            Ok(_) => handle(&line, host),
            Err(error) => Err(error),
        },
    };
    let reply = match reply {
        Ok(mut reply) => {
            reply["ok"] = true.into();
            reply
        }
        Err(error) => json!({"ok": false, "error": format!("{error:#}")}),
    };
    if let Ok(mut bytes) = serde_json::to_vec(&reply) {
        bytes.push(b'\n');
        let _ = connection.write_all(&bytes);
    }
}

fn op(line: &str) -> Result<String> {
    #[derive(serde::Deserialize)]
    struct Op {
        op: String,
    }
    Ok(serde_json::from_str::<Op>(line)?.op)
}

fn handle(line: &str, host: Pid) -> Result<Value> {
    let request: Value = serde_json::from_str(line)?;
    match request["op"].as_str() {
        Some("resume") => resume(&request),
        Some("clock") => {
            set_clock(&request)?;
            Ok(json!({}))
        }
        Some("usage") => usage(),
        Some("stop") => {
            kill(host, Signal::SIGTERM).context("stop the host")?;
            Ok(json!({}))
        }
        Some("status") => Ok(json!({"ready": read_state().as_deref() == Some("ready")})),
        op => bail!("unknown op {op:?}"),
    }
}

fn resume(request: &Value) -> Result<Value> {
    let started = Instant::now();
    let entropy = set_clock_and_entropy(request)?;
    randomize_ports(&entropy)?;
    let clock_ms = elapsed_ms(started);
    limit_memory(request["memory_max_bytes"].as_u64())?;
    let limited_ms = elapsed_ms(started);
    let token = request["token"].as_str().context("token missing")?;
    hand_to_host(RESUME, token.as_bytes())?;
    if request["mount_code"] == true {
        mount_code()?;
    }
    let code_ms = elapsed_ms(started);
    mount_slot()?;
    mount_scratch()?;
    fs::write(SLOT_MOUNTED, "")?;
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

/// The request line goes before the host imports the code, the build's memory peak.
fn prepare(line: String) -> Result<Value> {
    #[derive(serde::Deserialize)]
    struct Prepare<'a> {
        #[serde(borrow)]
        code: &'a serde_json::value::RawValue,
        realtime_ns: u64,
        entropy: &'a str,
        memory_max_bytes: u64,
        await_s: f64,
    }
    let request: Prepare = serde_json::from_str(&line)?;
    set_clock_and_entropy(
        &json!({"realtime_ns": request.realtime_ns, "entropy": request.entropy}),
    )?;
    limit_memory(Some(request.memory_max_bytes))?;
    mount_code()?;
    hand_to_host(PREPARE, request.code.get().as_bytes())?;
    let timeout = Duration::from_secs_f64(request.await_s);
    drop(line);
    await_state(&["prepared"], timeout)?;
    Ok(json!({}))
}

fn limit_memory(max_bytes: Option<u64>) -> Result<()> {
    let max_bytes = max_bytes.context("memory_max_bytes missing")?;
    fs::write(format!("{ACTOR_CGROUP}/memory.max"), max_bytes.to_string())
        .context("limit the actor's memory")
}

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

fn send_code(connection: &mut VsockStream, line: &str) -> Result<()> {
    use base64::{engine::general_purpose::STANDARD, write::EncoderWriter};
    #[derive(serde::Deserialize)]
    struct Read<'a> {
        path: &'a str,
    }
    let request: Read = serde_json::from_str(line)?;
    crate::bundle::validate_path(request.path)?;
    let mut file = File::open(Path::new("/customer").join(request.path))?;
    let mut out = std::io::BufWriter::new(connection);
    out.write_all(br#"{"ok":true,"data":""#)?;
    let mut encoder = EncoderWriter::new(&mut out, &STANDARD);
    std::io::copy(&mut file, &mut encoder)?;
    encoder.finish()?;
    drop(encoder);
    out.write_all(b"\"}\n")?;
    out.flush()?;
    Ok(())
}

fn usage() -> Result<Value> {
    let memory = fs::read_to_string(format!("{ACTOR_CGROUP}/memory.current"))
        .context("read the actor's memory")?;
    Ok(json!({
        "memory_bytes": memory.trim().parse::<u64>()?,
        "cpu_usec": cpu_usec(&fs::read_to_string("/proc/stat")?),
    }))
}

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

/// Every VM restored from one size snapshot would pick its source ports from the same state, so a new
/// VM in a cell could reuse a connection's address that the cell's previous VM left behind.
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

/// The executor may run what it writes here.
fn mount_scratch() -> Result<()> {
    flush(SCRATCH_DISK)?;
    mount(
        Some(SCRATCH_DISK),
        "/scratch",
        Some("ext4"),
        MsFlags::MS_NOATIME | MsFlags::MS_NODEV | MsFlags::MS_NOSUID,
        None::<&str>,
    )
    .context("mount /scratch")
}

fn flush(device: &str) -> Result<()> {
    let disk = File::open(device)?;
    Errno::result(unsafe { libc::ioctl(disk.as_raw_fd(), BLKFLSBUF as _) })
        .with_context(|| format!("flush {device}"))?;
    Ok(())
}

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

/// Only the host may read what goes to it, and the executor writes `/tmp` too.
fn hand_to_host(path: &str, contents: &[u8]) -> Result<()> {
    let pending = format!("{path}.pending");
    let mut file = File::options()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&pending)
        .with_context(|| format!("create {pending}"))?;
    file.write_all(contents)?;
    std::os::unix::fs::fchown(&file, Some(UID), Some(UID))?;
    fs::rename(&pending, path).with_context(|| format!("place {path}"))
}

fn give(path: &str, uid: u32) -> Result<()> {
    chown(path, Some(Uid::from_raw(uid)), Some(Gid::from_raw(uid)))
        .with_context(|| format!("chown {path}"))
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/firecracker/guest.rs"]
mod tests;
