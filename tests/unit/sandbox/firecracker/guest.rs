use super::*;

#[test]
fn reads_options_from_the_kernel_command_line() {
    let options =
        boot_options("console=ttyS0 ro quiet fc_dns=169.254.169.254 fc_cp=http://10.0.0.2:7100");
    assert_eq!(options["fc_dns"], "169.254.169.254");
    assert_eq!(options["fc_cp"], "http://10.0.0.2:7100");
    assert!(!options.contains_key("ro"));
}

#[test]
fn names_why_the_host_stopped() {
    assert_eq!(exit_reason(0, false), "idle");
    assert_eq!(exit_reason(-9, false), "failed:-9");
    assert_eq!(exit_reason(0, true), "out_of_memory");
}

#[test]
fn decodes_entropy() {
    assert_eq!(decode_hex("00ff10").unwrap(), vec![0, 255, 16]);
    assert!(decode_hex("abc").is_err());
}

#[test]
fn counts_the_kills_in_the_actor_cgroup() {
    let events = "low 0\nhigh 0\nmax 7\noom 1\noom_kill 2\noom_group_kill 1\n";
    assert_eq!(memory_kills(events), 2);
    assert_eq!(memory_kills("low 0\nmax 0\n"), 0);
}

#[test]
fn cpu_time_leaves_out_idle_and_waiting() {
    let stat = "cpu  100 5 40 9000 30 2 3 7 0 0\ncpu0 100 5 40 9000 30 2 3 7 0 0\n";
    assert_eq!(cpu_usec(stat), 150 * 10_000);
}

#[test]
fn the_executor_is_what_shares_the_host_cgroup_with_init_and_the_host() {
    let kept = [Pid::from_raw(1), Pid::from_raw(57)];
    assert_eq!(
        executor_processes("1\n57\n63\n", &kept),
        vec![Pid::from_raw(63)]
    );
    assert!(executor_processes("1\n57\n", &kept).is_empty());
}

#[test]
fn every_memory_filesystem_has_a_size_and_only_tmp_is_open_to_the_executor() {
    let memory: Vec<_> = filesystems()
        .into_iter()
        .filter(|(_, _, kind, _)| *kind == "tmpfs")
        .map(|(_, target, _, data)| (target, data.unwrap()))
        .collect();
    assert_eq!(memory.len(), 3);
    for (target, data) in memory {
        assert!(data.contains("size="), "{target} has no size");
        assert_eq!(data.contains("mode=1777"), target == "/tmp");
    }
}

#[test]
fn what_the_host_is_handed_is_its_alone_and_follows_no_link() {
    use std::os::unix::fs::{MetadataExt, symlink};
    let directory = tempfile::tempdir().unwrap();
    let path = |name: &str| directory.path().join(name).display().to_string();
    let (resume, other) = (path("resume"), path("other"));
    fs::write(&other, "kept").unwrap();
    symlink(&other, &resume).unwrap();
    symlink(&other, format!("{resume}.pending")).unwrap();

    hand(&resume, "token", Uid::effective().as_raw()).unwrap();

    assert_eq!(fs::read_to_string(&resume).unwrap(), "token");
    assert_eq!(fs::read_to_string(&other).unwrap(), "kept");
    let handed = fs::symlink_metadata(&resume).unwrap();
    assert!(handed.is_file());
    assert_eq!(handed.mode() & 0o777, 0o600);
}

#[test]
fn the_scratch_disk_runs_what_the_executor_writes_but_holds_no_device_or_setuid_program() {
    let (flags, options) = scratch_mount();
    assert!(flags.contains(MsFlags::MS_NODEV | MsFlags::MS_NOSUID));
    assert!(!flags.contains(MsFlags::MS_NOEXEC));
    assert_eq!(options, "noinit_itable");
}
