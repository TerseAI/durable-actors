use super::*;

const SHAPE: VmShape = VmShape {
    vcpus: 1,
    memory_mib: 256,
};
const MINUTE: Duration = Duration::from_secs(60);
const HOUR: Duration = Duration::from_secs(3600);

const QUOTA: CodeQuota = CodeQuota {
    budget_bytes: 100,
    kept_per_project: 2,
    builds_per_project: 2,
    min_free_disk_share: 0.1,
};

fn store(root: &Path) -> CodeSnapshots {
    CodeSnapshots::new(root.into(), root.into(), QUOTA)
}

fn entry(project: &str, state: Snapshot) -> Entry {
    let project = project.to_owned();
    Entry { project, state }
}

fn built_for(project: &str, name: &str, used: Instant, bytes: u64) -> ((VmShape, String), Entry) {
    let snapshot = Snapshot::Built {
        directory: name.into(),
        used,
        bytes,
        disk_only: None,
    };
    ((SHAPE, name.to_owned()), entry(project, snapshot))
}

fn built(name: &str, used: Instant, bytes: u64) -> ((VmShape, String), Entry) {
    built_for(name, name, used, bytes)
}

fn building(name: &str, since: Instant) -> Entry {
    entry(name, Snapshot::Unavailable(Claim::starting(since)))
}

#[test]
fn a_build_is_claimed_once_while_it_runs() {
    let snapshots = store(Path::new("code"));
    let now = Instant::now();
    assert!(snapshots.claim_at(SHAPE, "a", "p", now, false));
    assert!(!snapshots.claim_at(SHAPE, "a", "p", now + HOUR, false));
}

#[test]
fn a_failed_build_is_claimed_again_after_a_wait_that_doubles() {
    let snapshots = store(Path::new("code"));
    let now = Instant::now();
    assert!(snapshots.claim_at(SHAPE, "a", "p", now, false));
    snapshots.failed_at(SHAPE, "a", true, now);
    assert!(!snapshots.claim_at(SHAPE, "a", "p", now + MINUTE / 2, false));
    assert!(snapshots.claim_at(SHAPE, "a", "p", now + MINUTE, false));
    snapshots.failed_at(SHAPE, "a", true, now + MINUTE);
    assert!(!snapshots.claim_at(SHAPE, "a", "p", now + 2 * MINUTE, false));
    assert!(snapshots.claim_at(SHAPE, "a", "p", now + 3 * MINUTE, false));
}

#[test]
fn a_build_that_keeps_failing_is_given_up() {
    let snapshots = store(Path::new("code"));
    let mut now = Instant::now();
    for _ in 0..MAX_FAILURES {
        assert!(snapshots.claim_at(SHAPE, "a", "p", now, false));
        snapshots.failed_at(SHAPE, "a", true, now);
        now += HOUR;
    }
    assert!(!snapshots.claim_at(SHAPE, "a", "p", now, false));
}

#[test]
fn code_that_cannot_be_built_gets_no_other_try() {
    let snapshots = store(Path::new("code"));
    let now = Instant::now();
    let error = anyhow::anyhow!("the customer's module drew randomness 2 times as it loaded");
    assert!(retried("guest did not reply"));
    assert!(!retried(&format!(
        "{:#}",
        error.context("guest request failed")
    )));
    assert!(snapshots.claim_at(SHAPE, "a", "p", now, false));
    snapshots.failed_at(SHAPE, "a", false, now);
    assert!(!snapshots.claim_at(SHAPE, "a", "p", now + HOUR, false));
}

#[test]
fn a_project_builds_only_its_share_at_once_and_leaves_others_theirs() {
    let snapshots = store(Path::new("code"));
    let now = Instant::now();
    assert!(snapshots.claim_at(SHAPE, "a", "p", now, false));
    assert!(snapshots.claim_at(SHAPE, "b", "p", now, false));
    assert!(!snapshots.claim_at(SHAPE, "c", "p", now, false));
    assert!(snapshots.claim_at(SHAPE, "d", "q", now, false));
    snapshots.failed_at(SHAPE, "a", true, now);
    assert!(snapshots.claim_at(SHAPE, "c", "p", now, false));
}

#[test]
fn no_build_starts_while_the_disk_is_short_of_free_space() {
    let snapshots = store(Path::new("code"));
    let now = Instant::now();
    assert!(!snapshots.claim_at(SHAPE, "a", "p", now, true));
    assert!(snapshots.claim_at(SHAPE, "a", "p", now, false));
}

#[test]
fn a_built_snapshot_is_not_claimed() {
    let snapshots = store(Path::new("code"));
    let now = Instant::now();
    assert!(snapshots.claim_at(SHAPE, "a", "p", now, false));
    snapshots.built(SHAPE, "a", true);
    assert!(!snapshots.claim_at(SHAPE, "a", "p", now + HOUR, false));
    let code = snapshots.get(SHAPE, "a").unwrap();
    assert_eq!(code.disk, PathBuf::from("code/v1-m256/a/code.img"));
    assert!(code.snapshot.is_some());
}

#[test]
fn a_deployment_with_only_its_code_disk_starts_from_it_and_is_claimed_again_after_a_while() {
    let snapshots = store(Path::new("code"));
    let now = Instant::now();
    assert!(snapshots.claim_at(SHAPE, "a", "p", now, false));
    snapshots.built(SHAPE, "a", false);
    snapshots.failed_at(SHAPE, "a", true, now);
    let code = snapshots.get(SHAPE, "a").unwrap();
    assert_eq!(code.disk, PathBuf::from("code/v1-m256/a/code.img"));
    assert!(code.snapshot.is_none());
    assert!(!snapshots.claim_at(SHAPE, "a", "p", now + MINUTE / 2, false));
    assert!(snapshots.claim_at(SHAPE, "a", "p", now + MINUTE, false));
    assert!(!snapshots.claim_at(SHAPE, "a", "p", now + HOUR, false));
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
    let snapshots = store(Path::new("code"));
    let key = snapshots.key("project", &bundle(), &CustomerSecrets::default());
    assert_eq!(key, bundle().key_in("project"));
}

#[test]
fn each_set_of_secret_values_has_its_own_key_beside_its_bundles() {
    let snapshots = store(Path::new("code"));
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
    let mut snapshots = Snapshots::from([
        built("code", start, 30),
        built("code.old", start, 30),
        built("code.new", start, 30),
        built("other.old", start, 30),
        ((SHAPE, "code.building".to_owned()), building("code", start)),
        ((larger, "code.old".to_owned()), building("code", start)),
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
    let snapshots = store(root.path());
    assert!(snapshots.claim(SHAPE, "code.old", "p"));
    tokio::fs::create_dir_all(snapshots.directory(SHAPE, "code.old")).await?;
    snapshots.keep(SHAPE, "code.old", true).await?;

    assert!(snapshots.claim(SHAPE, "code.new", "p"));
    snapshots.supersede(SHAPE, "code.new").await;

    assert!(snapshots.get(SHAPE, "code.old").is_none());
    assert!(!snapshots.directory(SHAPE, "code.old").exists());
    Ok(())
}

#[tokio::test]
async fn a_build_that_was_superseded_keeps_nothing() -> Result<()> {
    let root = tempfile::tempdir()?;
    let snapshots = store(root.path());
    assert!(snapshots.claim(SHAPE, "code.old", "p"));
    assert!(snapshots.claim(SHAPE, "code.new", "p"));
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
    let mut snapshots = Snapshots::from([
        built("oldest", start, 30),
        built("newest", start + 2 * MINUTE, 30),
        built("middle", start + MINUTE, 30),
        ((SHAPE, "building".to_owned()), building("building", start)),
    ]);
    let quota = CodeQuota {
        budget_bytes: 50,
        ..QUOTA
    };

    let evicted = evict(&mut snapshots, start + 3 * MINUTE, HOUR, &quota);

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

    let evicted = evict(&mut snapshots, start + 7 * HOUR, 6 * HOUR, &QUOTA);

    assert_eq!(evicted, vec![PathBuf::from("unused")]);
}

#[test]
fn a_project_keeps_only_its_share_of_snapshots_and_costs_others_none() {
    let start = Instant::now();
    let mut snapshots = Snapshots::from([
        built_for("p", "p-oldest", start, 10),
        built_for("p", "p-middle", start + MINUTE, 10),
        built_for("p", "p-newest", start + 2 * MINUTE, 10),
        built_for("q", "q-older-still", start - MINUTE, 10),
    ]);

    let evicted = evict(&mut snapshots, start + 3 * MINUTE, HOUR, &QUOTA);

    assert_eq!(evicted, vec![PathBuf::from("p-oldest")]);
    assert!(snapshots.contains_key(&(SHAPE, "q-older-still".to_owned())));
}

#[test]
fn old_failures_are_forgotten_so_their_deployment_gets_new_tries() {
    let snapshots = store(Path::new("code"));
    let now = Instant::now();
    assert!(snapshots.claim_at(SHAPE, "a", "p", now, false));
    snapshots.failed_at(SHAPE, "a", false, now);

    evict(
        &mut snapshots.snapshots.lock().unwrap(),
        now + 7 * HOUR,
        6 * HOUR,
        &QUOTA,
    );

    assert!(snapshots.claim_at(SHAPE, "a", "p", now + 7 * HOUR, false));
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
