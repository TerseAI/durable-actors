use super::*;

const SIZE: VmSize = VmSize {
    vcpus: 1,
    memory_mib: 256,
};
const MINUTE: Duration = Duration::from_secs(60);
const HOUR: Duration = Duration::from_secs(3600);

fn built(name: &str, used: Instant, bytes: u64) -> ((VmSize, String), Snapshot) {
    let snapshot = Snapshot::Built {
        directory: name.into(),
        used,
        bytes,
        disk_only_since: None,
    };
    ((SIZE, name.to_owned()), snapshot)
}

#[test]
fn a_failed_build_is_claimed_again_after_a_while() {
    let snapshots = DeploymentSnapshots::new("code".into());
    let now = Instant::now();
    assert!(snapshots.claim_at(SIZE, "a", now));
    assert!(!snapshots.claim_at(SIZE, "a", now + 9 * MINUTE));
    assert!(snapshots.claim_at(SIZE, "a", now + 10 * MINUTE));
    assert!(!snapshots.claim_at(SIZE, "a", now + 11 * MINUTE));
}

#[test]
fn a_deployment_with_only_its_code_disk_starts_from_it_until_its_snapshot_is_built() {
    let snapshots = DeploymentSnapshots::new("code".into());
    let now = Instant::now();
    assert!(snapshots.claim_at(SIZE, "a", now));
    assert!(snapshots.built(SIZE, "a", "code/a".into(), 0, false));
    let code = snapshots.get(SIZE, "a").unwrap();
    assert_eq!(code.disk, PathBuf::from("code/a/code.img"));
    assert!(code.snapshot.is_none());
    assert!(snapshots.claim_at(SIZE, "a", now + 10 * MINUTE));

    assert!(snapshots.built(SIZE, "a", "code/a".into(), 0, true));
    assert!(snapshots.get(SIZE, "a").unwrap().snapshot.is_some());
    assert!(!snapshots.claim_at(SIZE, "a", now + HOUR));
}

fn bundle() -> ActorBundle {
    ActorBundle {
        bucket: "code-bucket".into(),
        files: vec![crate::bundle::BundleFile {
            path: "actors.mjs".into(),
            object: "code/actors.mjs".into(),
            generation: 1,
            sha256: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".into(),
        }],
    }
}

fn secrets(value: &str) -> CustomerSecrets {
    serde_json::from_value(serde_json::json!({"API_KEY": value})).unwrap()
}

#[test]
fn each_set_of_secret_values_has_its_own_key_beside_its_bundles() {
    let snapshots = DeploymentSnapshots::new("code".into());
    let key = snapshots.key("project", &bundle(), &secrets("one"));
    assert_eq!(key, snapshots.key("project", &bundle(), &secrets("one")));
    assert_ne!(key, snapshots.key("project", &bundle(), &secrets("two")));
    assert_ne!(key, snapshots.key("other", &bundle(), &secrets("one")));
    assert_eq!(code_of(&key), bundle().key_in("project"));
}

#[test]
fn other_secrets_supersede_only_their_own_deployment_and_size() {
    let start = Instant::now();
    let larger = VmSize {
        vcpus: 2,
        memory_mib: 512,
    };
    let building = || Snapshot::Unavailable { since: start };
    let mut snapshots = Snapshots::from([
        built("code", start, 30),
        built("code.old", start, 30),
        built("code.new", start, 30),
        built("other.old", start, 30),
        ((SIZE, "code.building".to_owned()), building()),
        ((larger, "code.old".to_owned()), building()),
    ]);

    let mut superseded = superseded(&mut snapshots, SIZE, "code.new");
    superseded.sort();

    assert_eq!(superseded, ["code", "code.building", "code.old"]);
    assert_eq!(snapshots.len(), 3);
}

#[tokio::test]
async fn a_build_that_was_superseded_keeps_nothing() -> Result<()> {
    let root = tempfile::tempdir()?;
    let snapshots = DeploymentSnapshots::new(root.path().into());
    assert!(snapshots.claim(SIZE, "code.old"));
    assert!(snapshots.claim(SIZE, "code.new"));
    snapshots.supersede(SIZE, "code.new").await;
    tokio::fs::create_dir_all(snapshots.directory(SIZE, "code.old")).await?;

    assert!(snapshots.keep(SIZE, "code.old", true).await.is_err());

    assert!(snapshots.get(SIZE, "code.old").is_none());
    assert!(!snapshots.directory(SIZE, "code.old").exists());
    Ok(())
}

#[test]
fn snapshots_over_the_budget_go_least_recently_used_first() {
    let start = Instant::now();
    let building = Snapshot::Unavailable { since: start };
    let mut snapshots = Snapshots::from([
        built("oldest", start, 30),
        built("newest", start + 2 * MINUTE, 30),
        built("middle", start + MINUTE, 30),
        ((SIZE, "building".to_owned()), building),
    ]);

    let evicted = evict(&mut snapshots, start + 3 * MINUTE, HOUR, 50);

    assert_eq!(
        evicted,
        vec![PathBuf::from("middle"), PathBuf::from("oldest")]
    );
    assert!(snapshots.contains_key(&(SIZE, "building".to_owned())));
}
