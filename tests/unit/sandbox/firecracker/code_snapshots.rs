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
fn a_project_without_secrets_keeps_the_key_of_its_bundle() {
    let snapshots = CodeSnapshots::new("code".into());
    let key = snapshots.key("project", &bundle(), &CustomerSecrets::default());
    assert_eq!(key, bundle().key_in("project"));
}

#[test]
fn each_set_of_secret_values_has_its_own_key_beside_its_bundles() {
    let snapshots = CodeSnapshots::new("code".into());
    let key = snapshots.key("project", &bundle(), &secrets("one"));
    assert_eq!(key, snapshots.key("project", &bundle(), &secrets("one")));
    assert_ne!(key, snapshots.key("project", &bundle(), &secrets("two")));
    assert_ne!(key, bundle().key_in("project"));
    assert_eq!(code_of(&key), bundle().key_in("project"));
}

#[test]
fn other_secrets_supersede_only_their_own_deployment_and_shape() {
    let start = Instant::now();
    let larger = VmShape {
        vcpus: 2,
        memory_mib: 512,
    };
    let building = || Snapshot::Unavailable { since: start };
    let mut snapshots = Snapshots::from([
        built("code", start, 30),
        built("code.old", start, 30),
        built("code.new", start, 30),
        built("other.old", start, 30),
        ((SHAPE, "code.building".to_owned()), building()),
        ((larger, "code.old".to_owned()), building()),
    ]);

    let mut superseded = superseded(&mut snapshots, SHAPE, "code.new");
    superseded.sort();

    assert_eq!(superseded, ["code", "code.building", "code.old"]);
    assert_eq!(snapshots.len(), 3);
    assert!(snapshots.contains_key(&(SHAPE, "code.new".to_owned())));
    assert!(snapshots.contains_key(&(SHAPE, "other.old".to_owned())));
    assert!(snapshots.contains_key(&(larger, "code.old".to_owned())));
}

#[tokio::test]
async fn a_build_for_other_secrets_deletes_what_the_earlier_ones_built() -> Result<()> {
    let root = tempfile::tempdir()?;
    let snapshots = CodeSnapshots::new(root.path().into());
    assert!(snapshots.claim(SHAPE, "code.old"));
    tokio::fs::create_dir_all(snapshots.directory(SHAPE, "code.old")).await?;
    snapshots.keep(SHAPE, "code.old", true).await?;

    assert!(snapshots.claim(SHAPE, "code.new"));
    snapshots.supersede(SHAPE, "code.new").await;

    assert!(snapshots.get(SHAPE, "code.old").is_none());
    assert!(!snapshots.directory(SHAPE, "code.old").exists());
    Ok(())
}

#[tokio::test]
async fn a_build_that_was_superseded_keeps_nothing() -> Result<()> {
    let root = tempfile::tempdir()?;
    let snapshots = CodeSnapshots::new(root.path().into());
    assert!(snapshots.claim(SHAPE, "code.old"));
    assert!(snapshots.claim(SHAPE, "code.new"));
    snapshots.supersede(SHAPE, "code.new").await;
    tokio::fs::create_dir_all(snapshots.directory(SHAPE, "code.old")).await?;

    assert!(snapshots.keep(SHAPE, "code.old", true).await.is_err());

    assert!(snapshots.get(SHAPE, "code.old").is_none());
    assert!(!snapshots.directory(SHAPE, "code.old").exists());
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

fn mode(path: &Path) -> u32 {
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

#[tokio::test]
async fn only_the_agent_enters_a_snapshots_directory_and_the_jail_it_is_built_in() -> Result<()> {
    let root = tempfile::tempdir()?;
    let directory = root.path().join("v1-m256").join("code.new");
    std::fs::create_dir_all(&directory)?;
    let jail = Jail::placeholder(root.path(), "code-v1-m256", TEMPLATE_SLOT);
    std::fs::create_dir_all(&jail.root)?;

    create_private(&directory).await?;
    jail.seclude().await?;

    assert_eq!(mode(&directory), 0o700);
    assert_eq!(mode(jail.root.parent().unwrap()), 0o700);
    Ok(())
}
