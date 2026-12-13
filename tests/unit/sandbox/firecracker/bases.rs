use super::*;

#[test]
fn a_due_base_is_copied_out_of_a_parked_disk() -> Result<()> {
    let actor = ActorKey {
        project_id: "project".into(),
        actor_name: "Counter".into(),
        actor_id: "one".into(),
    };
    let snapshot = SnapshotRef {
        object: crate::storage::snapshot_object_name(&actor, 1, &format!("{:032x}", 1))?,
        state_version: 1,
        request_id: "request-1".into(),
        digest: "d1".into(),
    };
    let root = tempfile::tempdir()?;
    let parked = root
        .path()
        .join("files/cache/actors")
        .join(crate::node_cache::actor_digest(&actor));
    std::fs::create_dir_all(parked.join("db"))?;
    std::fs::write(parked.join("db/actor.sqlite"), b"pages")?;
    let record = serde_json::json!({
        "actor": actor.storage_key().as_str(),
        "snapshot": snapshot,
        "txid": 7,
        "base": true,
    });
    std::fs::write(parked.join("clean.json"), serde_json::to_vec(&record)?)?;
    let disk = root.path().join("slot.img");
    let formatted = std::process::Command::new("mke2fs")
        .args(["-q", "-t", "ext4", "-d"])
        .arg(root.path().join("files"))
        .arg(&disk)
        .arg("16M")
        .status()?;
    assert!(formatted.success());

    let (copy, copied, txid) = copy_out(&actor, &disk, &root.path().join("staging"))?.unwrap();

    assert_eq!((copied, txid), (snapshot, 7));
    assert_eq!(std::fs::read(&copy)?, b"pages");
    Ok(())
}
