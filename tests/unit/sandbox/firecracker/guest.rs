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

#[test]
fn the_executor_is_listed_once_in_the_image_passwd() {
    let listed = passwd_with_executor("root:x:0:0:root:/root:/bin/sh");
    assert_eq!(
        listed,
        "root:x:0:0:root:/root:/bin/sh\nexecutor:x:10001:10001::/tmp/home:/bin/sh\n"
    );
    assert_eq!(passwd_with_executor(&listed), listed);
    assert_eq!(passwd_with_executor("").lines().count(), 1);
}
