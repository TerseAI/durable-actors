//! A VM's output on the node's log pipeline: the Rust host's JSON lines come over vsock and are
//! printed with the sandbox and actor they belong to, since the agent's pod prints every VM's; the
//! serial console, when the guest has one, carries the kernel's lines. Init names why the guest
//! stopped on both.

use std::sync::{Arc, Mutex};

use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, BufReader},
    net::UnixListener,
    process::Child,
};

use serde_json::{Value, json};

use super::jail::{Jail, LOG_PORT};
use crate::actor::ActorKey;

/// The guest runs customer code, so a line longer than this arrives in pieces rather than
/// growing the agent's buffer.
const MAX_LINE: u64 = 1 << 20;
const MAX_CONNECTIONS: usize = 8;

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
    while let Some(line) = next_line(&mut reader).await {
        if let Some(reason) = line.trim().strip_prefix("FC_EXIT ") {
            *note.0.lock().unwrap() = Some(reason.trim().to_owned());
        }
        tracing::info!(event = "firecracker_console", vm = %vm, line = %line.trim_end());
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
    Ok(tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            // Each connection buffers up to a line, and any guest process can open one.
            let Ok(connection) = connections.clone().try_acquire_owned() else {
                continue;
            };
            let (note, source) = (note.clone(), source.clone());
            tokio::spawn(async move {
                let _connection = connection;
                let mut reader = BufReader::new(stream);
                while let Some(line) = next_line(&mut reader).await {
                    match line.trim().strip_prefix("FC_EXIT ") {
                        Some(reason) => *note.0.lock().unwrap() = Some(reason.trim().to_owned()),
                        None => {
                            println!("{}", tagged(source.as_ref(), line.trim_end_matches('\n')))
                        }
                    }
                }
            });
        }
    }))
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
