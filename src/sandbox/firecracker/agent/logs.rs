//! A VM's output on the node's log pipeline: the Rust host's JSON lines come over vsock and are
//! printed with the sandbox and actor they belong to, since the agent's pod prints every VM's; the
//! serial console, when the guest has one, carries the kernel's lines. Init names why the guest
//! stopped on both.

use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, BufReader},
    net::{UnixListener, UnixStream},
    process::Child,
};

use serde_json::{Value, json};

use super::jail::{Jail, LOG_PORT};
use crate::actor::ActorKey;

/// The guest runs customer code, so a line longer than this arrives in pieces rather than
/// growing the agent's buffer.
const MAX_LINE: u64 = 1 << 20;
const MAX_CONNECTIONS: usize = 8;
/// What the agent prints of one VM's lines, so no guest fills the node's log pipeline.
const LINES_PER_SECOND: u32 = 2_000;
/// What those lines may hold in all; a second's first line is printed whatever its length.
const BYTES_PER_SECOND: usize = 4 << 20;
/// A connection that stops in the middle of a line holds one of the VM's few and its buffer.
const PARTIAL_LINE_TIMEOUT: Duration = Duration::from_secs(60);

/// What the guest's init printed last before it powered off, as `FC_EXIT <reason>`.
#[derive(Clone, Default)]
pub(super) struct ExitNote(Arc<Mutex<Option<String>>>);

impl ExitNote {
    pub fn reason(&self) -> Option<String> {
        self.0.lock().unwrap().clone()
    }
}

/// Prints the VM's console, tagged with `vm`, and keeps its exit line.
pub(super) fn relay_console(vmm: &mut Child, vm: &str) -> ExitNote {
    let note = ExitNote::default();
    if let Some(stdout) = vmm.stdout.take() {
        tokio::spawn(print_console(stdout, vm.to_owned(), note.clone()));
    }
    if let Some(stderr) = vmm.stderr.take() {
        tokio::spawn(print_console(stderr, vm.to_owned(), note.clone()));
    }
    note
}

async fn print_console(stream: impl AsyncRead + Unpin, vm: String, note: ExitNote) {
    let mut reader = BufReader::new(stream);
    let mut limit = LineLimit::starting(Instant::now());
    while let Some(line) = next_line(&mut reader).await {
        if let Some(reason) = line.trim().strip_prefix("FC_EXIT ") {
            *note.0.lock().unwrap() = Some(reason.trim().to_owned());
        }
        if let Some(dropped) = limit.dropped_before(Instant::now()) {
            tracing::warn!(event = "firecracker_logs_dropped", vm = %vm, dropped);
        }
        if limit.admits(line.len()) {
            tracing::info!(event = "firecracker_console", vm = %vm, line = %line.trim_end());
        }
    }
}

/// Accepts the guest's log stream, which init reconnects after every restore.
pub(super) fn relay_host_logs(
    jail: &Jail,
    note: ExitNote,
    source: Option<LogSource>,
) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let name = format!("vsock_{LOG_PORT}");
    let _ = std::fs::remove_file(jail.path(&name));
    let listener = UnixListener::bind(jail.path(&name))?;
    // Firecracker connects as the VM's user.
    jail.give(&name)?;
    let connections = Arc::new(tokio::sync::Semaphore::new(MAX_CONNECTIONS));
    let relay = Relay {
        sandbox: source
            .as_ref()
            .map_or_else(|| jail.id.clone(), |source| source.sandbox.clone()),
        source,
        note,
        limit: Arc::new(Mutex::new(LineLimit::starting(Instant::now()))),
    };
    Ok(tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            // Each connection buffers up to a line, and any guest process can open one.
            let Ok(connection) = connections.clone().try_acquire_owned() else {
                continue;
            };
            let relay = relay.clone();
            tokio::spawn(async move {
                let _connection = connection;
                relay.print(stream).await;
            });
        }
    }))
}

/// What the log connections of one VM share.
#[derive(Clone)]
struct Relay {
    sandbox: String,
    source: Option<LogSource>,
    note: ExitNote,
    limit: Arc<Mutex<LineLimit>>,
}

impl Relay {
    async fn print(&self, stream: UnixStream) {
        let mut reader = BufReader::new(stream);
        while let Some(line) = next_log_line(&mut reader).await {
            match line.trim().strip_prefix("FC_EXIT ") {
                Some(reason) => *self.note.0.lock().unwrap() = Some(reason.trim().to_owned()),
                None => self.print_line(line.trim_end_matches('\n')),
            }
        }
    }

    fn print_line(&self, line: &str) {
        let mut limit = self.limit.lock().unwrap();
        if let Some(dropped) = limit.dropped_before(Instant::now()) {
            tracing::warn!(event = "firecracker_logs_dropped", sandbox_id = %self.sandbox, dropped);
        }
        if limit.admits(line.len()) {
            println!("{}", tagged(self.source.as_ref(), line));
        }
    }
}

/// One VM's allowance of [`LINES_PER_SECOND`] and [`BYTES_PER_SECOND`], refilled every second.
struct LineLimit {
    second: Instant,
    printed: u32,
    printed_bytes: usize,
    dropped: u64,
}

impl LineLimit {
    fn starting(now: Instant) -> Self {
        Self {
            second: now,
            printed: 0,
            printed_bytes: 0,
            dropped: 0,
        }
    }

    /// Starts a new second once the last is over, and returns the lines that one lost, if any.
    fn dropped_before(&mut self, now: Instant) -> Option<u64> {
        if now.duration_since(self.second) < Duration::from_secs(1) {
            return None;
        }
        let dropped = self.dropped;
        *self = Self::starting(now);
        (dropped > 0).then_some(dropped)
    }

    fn admits(&mut self, bytes: usize) -> bool {
        let fits = self.printed == 0 || self.printed_bytes + bytes <= BYTES_PER_SECOND;
        let admitted = fits && self.printed < LINES_PER_SECOND;
        match admitted {
            true => {
                self.printed += 1;
                self.printed_bytes += bytes;
            }
            false => self.dropped += 1,
        }
        admitted
    }
}

/// A template's VM has no actor yet, and its lines go out as they came.
fn tagged(source: Option<&LogSource>, line: &str) -> String {
    source.map_or_else(|| line.to_owned(), |source| source.tag(line))
}

/// The VM a log line came from.
#[derive(Clone)]
pub(super) struct LogSource {
    pub sandbox: String,
    pub actor: ActorKey,
}

impl LogSource {
    /// `line` naming its sandbox and actor, whatever it claimed; output that is no JSON event is
    /// wrapped in one.
    pub fn tag(&self, line: &str) -> String {
        let mut event = match serde_json::from_str(line) {
            Ok(Value::Object(event)) => event,
            _ => serde_json::Map::from_iter([
                ("event".to_owned(), json!("sandbox_output")),
                ("line".to_owned(), json!(line)),
            ]),
        };
        for (field, value) in [
            ("sandbox_id", &self.sandbox),
            ("project_id", &self.actor.project_id),
            ("actor_name", &self.actor.actor_name),
            ("actor_id", &self.actor.actor_id),
        ] {
            event.insert(field.to_owned(), json!(value));
        }
        Value::Object(event).to_string()
    }
}

/// The connection's next line, or none once it closed or stopped in the middle of one.
async fn next_log_line(reader: &mut (impl AsyncBufRead + Unpin)) -> Option<String> {
    if reader.fill_buf().await.ok()?.is_empty() {
        return None;
    }
    tokio::time::timeout(PARTIAL_LINE_TIMEOUT, next_line(reader))
        .await
        .ok()?
}

async fn next_line(reader: &mut (impl AsyncBufRead + Unpin)) -> Option<String> {
    let mut line = Vec::new();
    match reader.take(MAX_LINE).read_until(b'\n', &mut line).await {
        Ok(0) | Err(_) => None,
        Ok(_) => Some(String::from_utf8_lossy(&line).into_owned()),
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/logs.rs"]
mod tests;
