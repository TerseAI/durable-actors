use super::*;

#[test]
fn cpu_time_leaves_out_idle_and_waiting() {
    let stat = "cpu  100 5 40 9000 30 2 3 7 0 0\ncpu0 100 5 40 9000 30 2 3 7 0 0\n";
    assert_eq!(cpu_usec(stat), 150 * 10_000);
}

#[test]
fn the_working_set_leaves_out_inactive_page_cache() {
    let stat = "anon 3000\nfile 2400\nactive_file 100\ninactive_file 2300\n";
    assert_eq!(working_set(5_800, stat), 3_500);
}
