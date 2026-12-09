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

    /// Leaving root drops all capabilities; `no_new_privs` stops setuid programs regaining them.
    pub(super) fn run(&self, command: &mut Command, socket: &Path) -> Result<()> {
        std::fs::set_permissions(socket, std::fs::Permissions::from_mode(0o666))
            .context("open the executor socket to the executor")?;
        command.uid(self.0).gid(self.0);
        #[cfg(target_os = "linux")]
        unsafe {
            command.pre_exec(|| Ok(nix::sys::prctl::set_no_new_privs()?));
        }
        Ok(())
    }
}
