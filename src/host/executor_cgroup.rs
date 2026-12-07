//! The memory cgroup a microVM's init keeps for the executor. The host starts the executor in it,
//! so the actor's memory limit counts the executor and leaves the host out. Hosts elsewhere have
//! none.

use std::{
    ffi::{CStr, CString},
    io,
    os::unix::ffi::OsStrExt,
    path::PathBuf,
};

use anyhow::Result;
use nix::libc;
use tokio::process::Command;

pub(super) struct ExecutorCgroup(PathBuf);

impl ExecutorCgroup {
    pub(super) fn from_env() -> Option<Self> {
        std::env::var_os("DURABLE_ACTORS_EXECUTOR_CGROUP").map(|path| Self(path.into()))
    }

    /// Has `command`'s process join the cgroup before it runs the executor, so the cgroup is
    /// charged all the executor allocates. A process that cannot join does not start.
    pub(super) fn hold(&self, command: &mut Command) -> Result<()> {
        let members = CString::new(self.0.join("cgroup.procs").as_os_str().as_bytes())?;
        // SAFETY: between fork and exec the closure only opens, writes and closes a file.
        unsafe { command.pre_exec(move || join(&members)) };
        Ok(())
    }

    /// The cgroup's `memory.events`, which count the kernel's memory kills in it.
    pub(super) fn memory_events(&self) -> Option<String> {
        std::fs::read_to_string(self.0.join("memory.events")).ok()
    }
}

/// Writing 0 to a cgroup's member list moves the writer into it.
fn join(members: &CStr) -> io::Result<()> {
    // SAFETY: `members` is a valid C string, and the descriptor is closed before returning.
    unsafe {
        let list = libc::open(members.as_ptr(), libc::O_WRONLY | libc::O_CLOEXEC);
        if list < 0 {
            return Err(io::Error::last_os_error());
        }
        let written = libc::write(list, c"0".as_ptr().cast(), 1);
        let error = io::Error::last_os_error();
        libc::close(list);
        match written {
            1 => Ok(()),
            _ => Err(error),
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/host/executor_cgroup.rs"]
mod tests;
