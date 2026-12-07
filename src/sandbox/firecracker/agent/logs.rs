//! A VM's output on the node's log pipeline: the Rust host's JSON lines come over vsock and are
//! printed as they are, so Cloud Logging parses them as it does a pod's; the serial console, when
//! the guest has one, carries the kernel's lines. Init names why the guest stopped on both.

use std::sync::{Arc, Mutex};

use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, BufReader},
    net::UnixListener,
    process::Child,
};

use super::jail::{Jail, LOG_PORT};

/// The guest runs customer code, so a line longer than this arrives in pieces rather than
/// growing the agent's buffer.
const MAX_LINE: u64 = 1 << 20;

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
) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let name = format!("vsock_{LOG_PORT}");
    let _ = std::fs::remove_file(jail.path(&name));
    let listener = UnixListener::bind(jail.path(&name))?;
    // Firecracker connects as the VM's user.
    jail.give(&name)?;
    Ok(tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let note = note.clone();
            tokio::spawn(async move {
                let mut reader = BufReader::new(stream);
                while let Some(line) = next_line(&mut reader).await {
                    match line.trim().strip_prefix("FC_EXIT ") {
                        Some(reason) => *note.0.lock().unwrap() = Some(reason.trim().to_owned()),
                        None => println!("{}", line.trim_end_matches('\n')),
                    }
                }
            });
        }
    }))
}

async fn next_line(reader: &mut (impl AsyncBufRead + Unpin)) -> Option<String> {
    let mut line = Vec::new();
    match reader.take(MAX_LINE).read_until(b'\n', &mut line).await {
        Ok(0) | Err(_) => None,
        Ok(_) => Some(String::from_utf8_lossy(&line).into_owned()),
    }
}
