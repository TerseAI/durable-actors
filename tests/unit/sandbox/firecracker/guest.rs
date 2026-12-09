use super::*;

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
