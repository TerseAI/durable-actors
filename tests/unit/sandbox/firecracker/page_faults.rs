use super::pages_with_data;

#[test]
fn preload_takes_only_the_pages_that_hold_data() {
    const MIB: u64 = 1 << 20;
    let data = [
        (MIB, MIB + 4096),
        (3 * MIB, 5 * MIB + 1),
        (100 * MIB, 101 * MIB),
    ];
    assert_eq!(
        pages_with_data(&data, MIB, 8 * MIB, 2 * MIB),
        [0, 2 * MIB, 4 * MIB]
    );
    assert_eq!(pages_with_data(&data, 0, 4 * MIB, 4096).len(), 1 + 256);
}
