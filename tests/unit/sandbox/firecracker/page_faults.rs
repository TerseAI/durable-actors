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
