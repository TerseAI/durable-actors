use super::*;

#[test]
fn hosts_outside_a_vm_have_no_executor_user() {
    assert!(ExecutorUser::from_lookup(|_| None).unwrap().is_none());
}

#[test]
fn reads_the_executor_user_and_refuses_root() {
    let user = ExecutorUser::from_lookup(|_| Some("10001".into())).unwrap();
    assert_eq!(user.unwrap().0, 10001);
    assert!(ExecutorUser::from_lookup(|_| Some("0".into())).is_err());
    assert!(ExecutorUser::from_lookup(|_| Some("actor".into())).is_err());
}

#[cfg(target_os = "linux")]
mod as_root {
    use std::{
        os::unix::{fs::PermissionsExt, process::CommandExt},
        process::Command,
    };

    use nix::unistd::{Gid, Uid, setgid, setuid};

    use super::super::linux::{become_user_keeping, drop_capabilities, run_host_as};

    const HOST: u32 = 10000;
    const EXECUTOR: u32 = 10001;
    const HOST_CAPABILITIES: &str = "00000000000000e0";
    const NONE: &str = "0000000000000000";

    fn status(command: &mut Command) -> String {
        String::from_utf8(command.output().unwrap().stdout).unwrap()
    }

    fn field<'a>(status: &'a str, name: &str) -> &'a str {
        let line = status.lines().find(|line| line.starts_with(name));
        line.unwrap().split_whitespace().nth(1).unwrap()
    }

    fn as_executor(program: &str, drop: bool) -> Command {
        let mut command = Command::new(program);
        let kept = caps::CapsHashSet::from([
            caps::Capability::CAP_SETUID,
            caps::Capability::CAP_SETGID,
            caps::Capability::CAP_KILL,
        ]);
        unsafe {
            command.pre_exec(move || {
                become_user_keeping(HOST, &kept)?;
                setgid(Gid::from_raw(EXECUTOR))?;
                setuid(Uid::from_raw(EXECUTOR))?;
                if drop {
                    drop_capabilities()?;
                }
                Ok(())
            });
        }
        command
    }

    #[test]
    fn the_host_keeps_only_what_starts_and_stops_its_executor() {
        if !Uid::effective().is_root() {
            return;
        }
        let mut host = Command::new("cat");
        host.arg("/proc/self/status");
        run_host_as(&mut host, HOST);
        let status = status(&mut host);
        assert_eq!(field(&status, "Uid:"), HOST.to_string());
        assert_eq!(field(&status, "CapEff:"), HOST_CAPABILITIES);
        assert_eq!(field(&status, "CapPrm:"), HOST_CAPABILITIES);
    }

    #[test]
    fn the_executor_holds_no_capability() {
        if !Uid::effective().is_root() {
            return;
        }
        let kept = status(as_executor("cat", false).arg("/proc/self/status"));
        assert_eq!(field(&kept, "CapEff:"), HOST_CAPABILITIES);
        let dropped = status(as_executor("cat", true).arg("/proc/self/status"));
        assert_eq!(field(&dropped, "Uid:"), EXECUTOR.to_string());
        for set in ["CapInh:", "CapPrm:", "CapEff:", "CapAmb:"] {
            assert_eq!(field(&dropped, set), NONE, "{set}");
        }
        assert_eq!(field(&dropped, "NoNewPrivs:"), "1");
    }

    #[test]
    fn the_executor_cannot_write_where_only_the_host_may() {
        if !Uid::effective().is_root() {
            return;
        }
        let slot = tempfile::tempdir().unwrap();
        std::os::unix::fs::chown(slot.path(), Some(HOST), Some(HOST)).unwrap();
        std::fs::set_permissions(slot.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let mut write = as_executor("touch", true);
        let output = write.arg(slot.path().join("file")).output().unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("Permission denied"));
    }
}
