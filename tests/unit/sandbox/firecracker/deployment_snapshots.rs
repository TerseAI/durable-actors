use super::*;

const SIZE: VmSize = VmSize {
    vcpus: 1,
    memory_mib: 256,
};
const MINUTE: Duration = Duration::from_secs(60);
const HOUR: Duration = Duration::from_secs(3600);

#[test]
fn a_key_names_the_project_its_code_and_its_secrets_revision_the_same_on_every_node() {
    let refs = |revision: &str| vec![revision.to_owned()];
    let key = key("project", "bundle", &refs("ta-one"));
    assert_eq!(key, super::key("project", "bundle", &refs("ta-one")));
    assert_ne!(key, super::key("project", "bundle", &refs("ta-two")));
    assert_ne!(key, super::key("other", "bundle", &refs("ta-one")));
    assert_ne!(key, super::key("project", "other", &refs("ta-one")));
}

#[test]
fn snapshots_over_the_budget_or_unused_go_least_recently_used_first() {
    let start = Instant::now();
    let kept = |name: &str, used, bytes| ((SIZE, name.to_owned()), Kept { used, bytes });
    let mut snapshots = Snapshots::from([
        kept("oldest", start, 30),
        kept("newest", start + 2 * MINUTE, 30),
        kept("middle", start + MINUTE, 30),
    ]);

    let evicted = evict(&mut snapshots, start + 3 * MINUTE, HOUR, 50);

    assert_eq!(
        evicted,
        [(SIZE, "middle".to_owned()), (SIZE, "oldest".to_owned())]
    );
    assert!(evict(&mut snapshots, start + 3 * HOUR, HOUR, 50).len() == 1);
}
