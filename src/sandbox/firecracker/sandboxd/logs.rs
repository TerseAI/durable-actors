use std::{
    collections::BTreeMap,
    io::Write,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    time::Duration,
};

use serde_json::value::RawValue;
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, BufReader},
    net::UnixListener,
    process::Child,
    sync::{Semaphore, watch},
};

use super::jail::{Jail, LOG_PORT};
use crate::actor::ActorKey;

/// The guest runs customer code, so a line longer than this arrives in pieces rather than
/// growing the sandboxd's buffer.
const MAX_LINE: u64 = 1 << 20;
/// Init forwards logs on one connection; more from one VM are refused rather than buffered.
const CONNECTIONS_PER_VM: usize = 4;
const QUEUED_LINES: usize = 65_536;
/// Customer output waiting for stdout; past this it is dropped rather than held in memory.
const QUEUED_BYTES: usize = 32 << 20;
static QUEUED: AtomicUsize = AtomicUsize::new(0);

#[derive(Clone, Default)]
pub(super) struct ExitNote(Arc<watch::Sender<Option<String>>>);

impl ExitNote {
    pub fn reason(&self) -> Option<String> {
        self.0.borrow().clone()
    }

    /// The guest's exit line can reach the sandboxd just after its VMM exits.
    pub async fn settle(&self, grace: Duration) {
        let mut reason = self.0.subscribe();
        let _ = tokio::time::timeout(grace, reason.wait_for(Option::is_some)).await;
    }

    fn set(&self, reason: &str) {
        self.0.send_replace(Some(reason.trim().to_owned()));
    }
}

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
    let mut buffer = Vec::new();
    while next_line(&mut reader, &mut buffer).await {
        let line = String::from_utf8_lossy(&buffer);
        if let Some(reason) = line.trim().strip_prefix("FC_EXIT ") {
            note.set(reason);
        }
        tracing::info!(event = "firecracker_console", vm = %vm, line = %line.trim_end());
    }
}

pub(super) fn relay_host_logs(
    jail: &Jail,
    note: ExitNote,
    source: Option<LogSource>,
) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let name = format!("vsock_{LOG_PORT}");
    let _ = std::fs::remove_file(jail.path(&name));
    let listener = UnixListener::bind(jail.path(&name))?;
    jail.give(&name)?;
    let connections = Arc::new(Semaphore::new(CONNECTIONS_PER_VM));
    Ok(tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let Ok(permit) = connections.clone().try_acquire_owned() else {
                continue;
            };
            let (note, source) = (note.clone(), source.clone());
            tokio::spawn(async move {
                relay_connection(BufReader::new(stream), &note, source.as_ref()).await;
                drop(permit);
            });
        }
    }))
}

async fn relay_connection(
    mut reader: impl AsyncBufRead + Unpin,
    note: &ExitNote,
    source: Option<&LogSource>,
) {
    let mut buffer = Vec::new();
    while next_line(&mut reader, &mut buffer).await {
        let line = String::from_utf8_lossy(&buffer);
        let line = line.trim_end_matches('\n');
        match line.trim().strip_prefix("FC_EXIT ") {
            Some(reason) => note.set(reason),
            None => print(source.map_or_else(|| line.to_owned(), |source| source.tag(line))),
        }
    }
}

#[derive(Clone)]
pub(super) struct LogSource {
    fields: Arc<[(&'static str, Box<RawValue>); 4]>,
}

impl LogSource {
    pub fn new(sandbox: &str, actor: &ActorKey) -> Self {
        let raw = |value: &str| serde_json::value::to_raw_value(value).expect("strings serialize");
        Self {
            fields: Arc::new([
                ("sandbox_id", raw(sandbox)),
                ("project_id", raw(&actor.project_id)),
                ("actor_name", raw(&actor.actor_name)),
                ("actor_id", raw(&actor.actor_id)),
            ]),
        }
    }

    /// Fields are kept as written, so a host's event is only re-joined, not re-encoded. The
    /// guest's own claim to these fields is replaced.
    pub fn tag(&self, line: &str) -> String {
        let fallback;
        let mut event = match serde_json::from_str::<BTreeMap<&str, &RawValue>>(line) {
            Ok(event) => event,
            Err(_) => {
                fallback = serde_json::value::to_raw_value(line).expect("strings serialize");
                BTreeMap::from([("event", sandbox_output()), ("line", &*fallback)])
            }
        };
        for (field, value) in self.fields.iter() {
            event.insert(field, value);
        }
        serde_json::to_string(&event).expect("raw values serialize")
    }
}

fn sandbox_output() -> &'static RawValue {
    static EVENT: OnceLock<Box<RawValue>> = OnceLock::new();
    EVENT.get_or_init(|| {
        serde_json::value::to_raw_value("sandbox_output").expect("strings serialize")
    })
}

fn print(line: String) {
    let size = line.len();
    if QUEUED.fetch_add(size, Ordering::Relaxed) + size > QUEUED_BYTES
        || output().try_send(line).is_err()
    {
        QUEUED.fetch_sub(size, Ordering::Relaxed);
    }
}

fn output() -> &'static mpsc::SyncSender<String> {
    static OUTPUT: OnceLock<mpsc::SyncSender<String>> = OnceLock::new();
    OUTPUT.get_or_init(|| {
        let (lines, queued) = mpsc::sync_channel(QUEUED_LINES);
        std::thread::spawn(move || write_lines(queued));
        lines
    })
}

fn write_lines(queued: mpsc::Receiver<String>) {
    let mut out = std::io::BufWriter::new(std::io::stdout());
    while let Ok(line) = queued.recv() {
        write_line(&mut out, &line);
        while let Ok(line) = queued.try_recv() {
            write_line(&mut out, &line);
        }
        let _ = out.flush();
    }
}

fn write_line(out: &mut impl Write, line: &str) {
    let _ = writeln!(out, "{line}");
    QUEUED.fetch_sub(line.len(), Ordering::Relaxed);
}

async fn next_line(reader: &mut (impl AsyncBufRead + Unpin), buffer: &mut Vec<u8>) -> bool {
    buffer.clear();
    matches!(reader.take(MAX_LINE).read_until(b'\n', buffer).await, Ok(read) if read > 0)
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/logs.rs"]
mod tests;
