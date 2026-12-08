use super::*;

const PAGE: u64 = 2 << 20;

#[test]
fn a_guest_that_touches_all_its_memory_records_only_its_first_pages() {
    let mut hot = HotPages::default();
    for page in 0..1024 {
        hot.add(page * PAGE, PAGE);
    }
    let first: Vec<u64> = (0..MAX_HOT_BYTES / PAGE).map(|page| page * PAGE).collect();
    assert_eq!(hot.offsets, first);
}

#[test]
fn adjoining_hot_pages_are_given_together_up_to_a_batch() {
    const SMALL: u64 = 4096;
    let hot = [5 * SMALL, 0, SMALL, 9 * SMALL, 2 * SMALL, SMALL];
    assert_eq!(
        runs(&hot, SMALL, BATCH_BYTES),
        [0..3 * SMALL, 5 * SMALL..6 * SMALL, 9 * SMALL..10 * SMALL]
    );
    assert_eq!(
        runs(&hot, SMALL, 2 * SMALL),
        [
            0..2 * SMALL,
            2 * SMALL..3 * SMALL,
            5 * SMALL..6 * SMALL,
            9 * SMALL..10 * SMALL
        ]
    );
    assert_eq!(runs(&[0, PAGE], PAGE, PAGE), [0..PAGE, PAGE..2 * PAGE]);
}

#[test]
fn a_buffer_splits_into_runs_of_zero_pages_and_others() {
    let mut buffer = vec![0u8; 5 * 4096];
    buffer[4096] = 1;
    buffer[3 * 4096 - 1] = 1;
    let split: Vec<(std::ops::Range<usize>, bool)> = spans(&buffer, 4096)
        .into_iter()
        .map(|span| (span.bytes, span.zeros))
        .collect();
    assert_eq!(
        split,
        [
            (0..4096, true),
            (4096..3 * 4096, false),
            (3 * 4096..5 * 4096, true)
        ]
    );
}

#[test]
fn a_fault_is_answered_with_the_block_around_it() {
    assert_eq!(
        around(70 << 10, READ_AROUND_BYTES, 1 << 30),
        64 << 10..128 << 10
    );
    assert_eq!(around(0, READ_AROUND_BYTES, 1 << 30), 0..64 << 10);
    assert_eq!(
        around((1 << 20) + 4096, ZERO_AROUND_BYTES, (1 << 20) + 8192),
        1 << 20..(1 << 20) + 8192
    );
    assert_eq!(around(3 * PAGE + 5, PAGE, 8 * PAGE), 3 * PAGE..4 * PAGE);
}

#[test]
fn a_guest_waits_on_the_nodes_pool_until_the_deadline() {
    use std::time::Duration;
    assert!(!starved(Duration::ZERO));
    assert!(!starved(STARVED_AFTER - Duration::from_millis(1)));
    assert!(starved(STARVED_AFTER));
}

#[test]
fn a_vm_holds_the_pages_it_was_given() {
    let memory = GuestMemory::default();
    assert_eq!(memory.held_mib(), 0);

    memory.give(PAGE);
    memory.give(PAGE);

    assert_eq!(memory.held_mib(), 4);
}

#[test]
fn the_first_reason_to_stop_a_vm_stands() {
    let memory = GuestMemory::default();
    assert_eq!(memory.stop(), None);

    memory.give_up(Stop::Starved);
    memory.give_up(Stop::Unserved);

    assert_eq!(memory.stop(), Some(Stop::Starved));
}

#[test]
fn only_the_pages_a_sparse_file_holds_have_data() -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    let memory = tempfile::tempfile()?;
    memory.set_len(3 * PAGE)?;
    memory.write_all_at(&[1], 2 * PAGE - 1)?;

    assert!(!has_data(&memory, 0, PAGE));
    assert!(has_data(&memory, PAGE, PAGE));
    assert!(!has_data(&memory, 2 * PAGE, PAGE));
    assert!(!has_data(&memory, 3 * PAGE, PAGE));
    Ok(())
}
