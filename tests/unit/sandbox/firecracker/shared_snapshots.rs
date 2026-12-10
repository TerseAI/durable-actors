use super::*;
use crate::bucket::FileBucket;

#[test]
fn a_key_names_the_project_its_code_and_its_secrets_revision_the_same_on_every_node() {
    let refs = |revision: &str| vec![revision.to_owned()];
    let key = key("project", "bundle", &refs("ta-one"));
    assert_eq!(key, super::key("project", "bundle", &refs("ta-one")));
    assert_ne!(key, super::key("project", "bundle", &refs("ta-two")));
    assert_ne!(key, super::key("other", "bundle", &refs("ta-one")));
    assert_ne!(key, super::key("project", "other", &refs("ta-one")));
}

#[tokio::test]
async fn objects_no_live_kind_of_node_wants_are_deleted() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let bucket = Arc::new(FileBucket::new(directory.path().into())?);
    for object in [
        "live/v1-m512/kept/manifest.json",
        "live/v1-m512/kept/b1/memory.zst",
        "live/v1-m512/gone/manifest.json",
        "old/v1-m512/kept/manifest.json",
    ] {
        bucket
            .compare_and_swap(object, None, b"{}".to_vec().into())
            .await?;
    }
    let shared = SharedSnapshots::new(bucket.clone(), Arc::new(crate::sandbox::secrets::NoSecrets));
    let wanted = HashSet::from(["live/v1-m512/kept/".to_owned()]);

    let (present, deleted, failed) = shared.sweep(&bucket.list("").await?, &wanted).await;

    assert_eq!(present, wanted);
    assert_eq!((deleted, failed), (2, 0));
    assert_eq!(
        bucket.list("").await?,
        [
            "live/v1-m512/kept/b1/memory.zst",
            "live/v1-m512/kept/manifest.json"
        ]
    );
    Ok(())
}

#[test]
fn a_build_goes_to_the_serving_node_of_its_kind_with_the_most_free_memory() {
    let node = |runtime: &str, vcpus, used_mib, draining| Inventory {
        runtime: Some(runtime.into()),
        uncapped_vcpus: vcpus,
        memory_mib: 1000,
        used_mib,
        draining,
        ..Default::default()
    };
    let daemons = HashMap::from([
        ("a".to_owned(), node("live", 4, 600, false)),
        ("b".to_owned(), node("live", 4, 200, false)),
        ("c".to_owned(), node("live", 4, 0, true)),
        ("d".to_owned(), node("live", 8, 0, false)),
        ("e".to_owned(), node("old", 4, 0, false)),
    ]);
    assert_eq!(builder(&daemons, "live", 4), Some("b"));
    assert_eq!(builder(&daemons, "next", 4), None);
}
