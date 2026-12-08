//! The memory cgroup a microVM's init keeps for the actor. The executor starts beside the host,
//! and init moves it into the cgroup once the host has parked with it warm, so the actor's memory
//! limit counts what the executor allocates from then on and leaves out its own start and the
//! host. The host only reads the cgroup. Hosts elsewhere have none.

use std::path::PathBuf;

pub(super) struct ExecutorCgroup(PathBuf);

impl ExecutorCgroup {
    pub(super) fn from_env() -> Option<Self> {
        std::env::var_os("DURABLE_ACTORS_EXECUTOR_CGROUP").map(|path| Self(path.into()))
    }

    /// The cgroup's `memory.events`, which count the kernel's memory kills in it.
    pub(super) fn memory_events(&self) -> Option<String> {
        std::fs::read_to_string(self.0.join("memory.events")).ok()
    }
}
