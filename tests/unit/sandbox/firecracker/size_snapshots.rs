use super::*;

#[test]
fn a_size_takes_a_place_only_while_fewer_than_the_most_are_taken() {
    let snapshots = SizeSnapshots::new(Budget::new(1024));
    let size = |memory_mib| VmSize {
        vcpus: 1,
        memory_mib,
    };
    assert!(snapshots.claim(size(256), 2));
    assert!(snapshots.claim(size(384), 2));
    assert!(!snapshots.claim(size(512), 2));
    assert!(snapshots.claim(size(256), 2));
}
