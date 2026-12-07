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
fn memory_is_what_processes_and_memory_filesystems_hold() {
    let meminfo = "MemTotal: 384000 kB\nCached: 90000 kB\nAnonPages: 50000 kB\nShmem: 2000 kB\n";
    assert_eq!(memory_bytes(meminfo), 52_000 * 1024);
}

#[test]
fn cpu_time_leaves_out_idle_and_waiting() {
    let stat = "cpu  100 5 40 9000 30 2 3 7 0 0\ncpu0 100 5 40 9000 30 2 3 7 0 0\n";
    assert_eq!(cpu_usec(stat), 150 * 10_000);
}
