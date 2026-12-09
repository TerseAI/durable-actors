//! In a microVM the executor runs as its own user, so the actor's code reaches nothing the host
//! owns, its database disk included.

use std::{os::unix::fs::PermissionsExt, path::Path};

use anyhow::{Context, Result, ensure};
use tokio::process::Command;

pub(super) struct ExecutorUser(u32);

impl ExecutorUser {
    pub(super) fn from_env() -> Result<Option<Self>> {
        let Ok(uid) = std::env::var("DURABLE_ACTORS_EXECUTOR_UID") else {
            return Ok(None);
        };
        let uid = uid.parse().context("DURABLE_ACTORS_EXECUTOR_UID")?;
        ensure!(uid != 0, "the executor cannot run as root");
        Ok(Some(Self(uid)))
    }

    pub(super) fn run(&self, command: &mut Command, socket: &Path) -> Result<()> {
        std::fs::set_permissions(socket, std::fs::Permissions::from_mode(0o666))
            .context("open the executor socket to the executor")?;
        command.uid(self.0).gid(self.0);
        #[cfg(target_os = "linux")]
        unsafe {
            command.pre_exec(linux::drop_capabilities);
        }
        Ok(())
    }
}

#[cfg(target_os = "linux")]
pub(crate) use linux::run_host_as;

#[cfg(target_os = "linux")]
mod linux {
    use std::{io, os::unix::process::CommandExt};

    use caps::{CapSet, Capability, CapsHashSet};
    use nix::{
        sys::prctl,
        unistd::{Gid, Uid, setgid, setgroups, setuid},
    };

    /// What the host needs to start its executor as another user and to stop it.
    const HOST_CAPABILITIES: [Capability; 3] = [
        Capability::CAP_SETUID,
        Capability::CAP_SETGID,
        Capability::CAP_KILL,
    ];

    pub(crate) fn run_host_as(command: &mut std::process::Command, uid: u32) {
        let kept = CapsHashSet::from(HOST_CAPABILITIES);
        unsafe {
            command.pre_exec(move || become_user_keeping(uid, &kept));
        }
    }

    /// Only ambient capabilities survive the exec of a program that is not root's.
    fn become_user_keeping(uid: u32, kept: &CapsHashSet) -> io::Result<()> {
        prctl::set_keepcaps(true)?;
        setgroups(&[])?;
        setgid(Gid::from_raw(uid))?;
        setuid(Uid::from_raw(uid))?;
        for set in [CapSet::Permitted, CapSet::Effective, CapSet::Inheritable] {
            caps::set(None, set, kept).map_err(io::Error::other)?;
        }
        for capability in kept {
            caps::raise(None, CapSet::Ambient, *capability).map_err(io::Error::other)?;
        }
        Ok(())
    }

    /// Changing between two users who are not root keeps capabilities, so they go here.
    pub(super) fn drop_capabilities() -> io::Result<()> {
        for set in [
            CapSet::Ambient,
            CapSet::Inheritable,
            CapSet::Effective,
            CapSet::Permitted,
        ] {
            caps::clear(None, set).map_err(io::Error::other)?;
        }
        prctl::set_no_new_privs()?;
        Ok(())
    }
}
