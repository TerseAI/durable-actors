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
