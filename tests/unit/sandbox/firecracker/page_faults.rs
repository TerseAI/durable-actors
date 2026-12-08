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
