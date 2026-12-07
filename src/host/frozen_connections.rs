//! A suspended VM's storage connections died while it was parked. A write to one waits out TCP
//! retransmits before its client reconnects, so the resumed host shuts them first.

use std::{
    mem::ManuallyDrop,
    net::{Shutdown, TcpStream},
    os::fd::{FromRawFd, RawFd},
};

const TLS_PORT: u16 = 443;

/// Shuts every connection the process holds to a TLS port, which is how it reaches storage; the
/// control plane and the node cache are reached on other ports and reconnect on their own.
pub(super) fn shut() -> usize {
    open_descriptors()
        .into_iter()
        .filter(|fd| shut_if_tls(*fd))
        .count()
}

fn open_descriptors() -> Vec<RawFd> {
    let Ok(entries) = std::fs::read_dir("/proc/self/fd") else {
        return Vec::new();
    };
    entries
        .filter_map(|entry| entry.ok()?.file_name().to_str()?.parse().ok())
        .collect()
}

fn shut_if_tls(fd: RawFd) -> bool {
    // Borrowed, never closed: the descriptor stays its client's. One that is no TCP connection
    // has no peer address.
    let stream = ManuallyDrop::new(unsafe { TcpStream::from_raw_fd(fd) });
    stream
        .peer_addr()
        .is_ok_and(|peer| peer.port() == TLS_PORT && stream.shutdown(Shutdown::Both).is_ok())
}
