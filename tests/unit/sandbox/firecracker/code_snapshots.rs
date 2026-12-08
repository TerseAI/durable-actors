use super::*;

const SHAPE: VmShape = VmShape {
    vcpus: 1,
    memory_mib: 256,
};
const MINUTE: Duration = Duration::from_secs(60);
const HOUR: Duration = Duration::from_secs(3600);

fn built(name: &str, used: Instant, bytes: u64) -> ((VmShape, String), Snapshot) {
    let snapshot = Snapshot::Built {
        directory: name.into(),
        used,
        bytes,
        disk_only_since: None,
    };
    ((SHAPE, name.to_owned()), snapshot)
}

#[test]
fn a_failed_build_is_claimed_again_after_a_while() {
    let snapshots = CodeSnapshots::new("code".into());
    let now = Instant::now();
    assert!(snapshots.claim_at(SHAPE, "a", now));
    assert!(!snapshots.claim_at(SHAPE, "a", now + 9 * MINUTE));
    assert!(snapshots.claim_at(SHAPE, "a", now + 10 * MINUTE));
    assert!(!snapshots.claim_at(SHAPE, "a", now + 11 * MINUTE));
}

#[test]
fn a_built_snapshot_is_not_claimed() {
    let snapshots = CodeSnapshots::new("code".into());
    let now = Instant::now();
    assert!(snapshots.claim_at(SHAPE, "a", now));
    snapshots.built(SHAPE, "a", true);
    assert!(!snapshots.claim_at(SHAPE, "a", now + HOUR));
    let code = snapshots.get(SHAPE, "a").unwrap();
    assert_eq!(code.disk, PathBuf::from("code/v1-m256/a/code.img"));
    assert!(code.snapshot.is_some());
}

#[test]
fn a_deployment_with_only_its_code_disk_starts_from_it_and_is_claimed_again_after_a_while() {
    let snapshots = CodeSnapshots::new("code".into());
    let now = Instant::now();
    assert!(snapshots.claim_at(SHAPE, "a", now));
    snapshots.built(SHAPE, "a", false);
    let code = snapshots.get(SHAPE, "a").unwrap();
    assert_eq!(code.disk, PathBuf::from("code/v1-m256/a/code.img"));
    assert!(code.snapshot.is_none());
    assert!(!snapshots.claim_at(SHAPE, "a", now + 9 * MINUTE));
    assert!(snapshots.claim_at(SHAPE, "a", now + 10 * MINUTE));
    assert!(!snapshots.claim_at(SHAPE, "a", now + 11 * MINUTE));
    assert!(snapshots.get(SHAPE, "a").is_some());
}

#[test]
fn snapshots_over_the_budget_go_least_recently_used_first() {
    let start = Instant::now();
    let building = Snapshot::Unavailable { since: start };
    let mut snapshots = Snapshots::from([
        built("oldest", start, 30),
        built("newest", start + 2 * MINUTE, 30),
        built("middle", start + MINUTE, 30),
        ((SHAPE, "building".to_owned()), building),
    ]);

    let evicted = evict(&mut snapshots, start + 3 * MINUTE, HOUR, 50);

    assert_eq!(
        evicted,
        vec![PathBuf::from("middle"), PathBuf::from("oldest")]
    );
    assert!(snapshots.contains_key(&(SHAPE, "newest".to_owned())));
    assert!(snapshots.contains_key(&(SHAPE, "building".to_owned())));
}

#[test]
fn unused_snapshots_go_even_within_the_budget() {
    let start = Instant::now();
    let mut snapshots = Snapshots::from([
        built("unused", start, 30),
        built("used", start + 2 * HOUR, 30),
    ]);

    let evicted = evict(&mut snapshots, start + 7 * HOUR, 6 * HOUR, 100);

    assert_eq!(evicted, vec![PathBuf::from("unused")]);
}
