use super::*;

#[test]
fn a_clean_idle_exit_parks_the_database() {
    assert_eq!(
        classify(false, Some("idle unmounted"), false),
        Exit::Unmounted
    );
}

#[test]
fn a_host_failure_that_unmounted_parks_and_is_reported() {
    assert_eq!(
        classify(false, Some("failed:1 unmounted"), false),
        Exit::Failed
    );
    assert_eq!(
        classify(false, Some("failed:-9 unmounted"), false),
        Exit::Failed
    );
}

#[test]
fn a_host_failure_that_did_not_unmount_was_killed() {
    assert_eq!(
        classify(false, Some("failed:1"), false),
        Exit::Killed(KillReason::Killed)
    );
}

#[test]
fn running_out_of_memory_in_the_guest_or_on_the_node_is_a_kill() {
    assert_eq!(
        classify(false, Some("out_of_memory unmounted"), false),
        Exit::Killed(KillReason::OutOfMemory)
    );
    assert_eq!(
        classify(false, None, true),
        Exit::Killed(KillReason::OutOfMemory)
    );
}

#[test]
fn a_vm_that_stopped_without_its_init_saying_why_was_killed() {
    assert_eq!(
        classify(false, None, false),
        Exit::Killed(KillReason::Killed)
    );
}

#[test]
fn a_retired_vm_is_no_kill_even_if_it_ran_out_of_memory() {
    assert_eq!(classify(true, None, true), Exit::Retired);
}
