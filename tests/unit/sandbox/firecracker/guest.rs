use super::*;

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
