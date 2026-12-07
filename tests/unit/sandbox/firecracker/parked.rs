use super::*;

const HOUR: Duration = Duration::from_secs(3600);

fn image(name: &str, age: Duration, bytes: u64, now: SystemTime) -> ParkedImage {
    ParkedImage {
        path: name.into(),
        modified: now - age,
        bytes,
    }
}

#[test]
fn images_past_the_retention_go_even_with_room_on_disk() {
    let now = SystemTime::now();
    let images = vec![
        image("old", 73 * HOUR, 10, now),
        image("young", HOUR, 10, now),
    ];
    assert_eq!(
        evictions(images, now, 72 * HOUR, 0, 100),
        vec![PathBuf::from("old")]
    );
}

#[test]
fn a_full_disk_evicts_the_oldest_until_it_fits() {
    let now = SystemTime::now();
    let images = vec![
        image("newest", HOUR, 30, now),
        image("oldest", 3 * HOUR, 30, now),
        image("middle", 2 * HOUR, 30, now),
    ];
    assert_eq!(
        evictions(images, now, 72 * HOUR, 150, 100),
        vec![PathBuf::from("oldest"), PathBuf::from("middle")]
    );
}

fn actor(id: &str) -> ActorKey {
    ActorKey {
        project_id: "project".into(),
        actor_name: "Counter".into(),
        actor_id: id.into(),
    }
}

#[tokio::test]
async fn a_parked_disk_comes_back_for_its_actor_only() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let parked = ParkedDatabases::new(directory.path().join("parked"), 72 * HOUR, 0.8);
    let disk = directory.path().join("slot.img");
    std::fs::write(&disk, b"db")?;
    parked.park(&actor("a"), &disk).await?;
    assert!(parked.take(&actor("b")).is_none());
    let taken = parked.take(&actor("a")).unwrap();
    assert_eq!(std::fs::read(taken.disk)?, b"db");
    assert!(taken.snapshot.is_none());
    Ok(())
}

#[tokio::test]
async fn a_suspended_vm_keeps_its_snapshot_beside_its_disk() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let parked = ParkedDatabases::new(directory.path().join("parked"), 72 * HOUR, 0.8);
    let file = |name: &str, bytes: &[u8]| -> Result<PathBuf> {
        let path = directory.path().join(name);
        std::fs::write(&path, bytes)?;
        Ok(path)
    };
    let info = SnapshotInfo {
        shape: VmShape {
            vcpus: 1,
            memory_mib: 384,
        },
        token: "token".into(),
    };
    let (disk, vmstate, memory) = (file("d", b"db")?, file("v", b"state")?, file("m", b"ram")?);
    parked
        .suspend(&actor("a"), &disk, &vmstate, &memory, &info)
        .await?;
    let snapshot = parked.take(&actor("a")).unwrap().snapshot.unwrap();
    assert_eq!(std::fs::read(snapshot.memory)?, b"ram");
    assert_eq!(snapshot.info.token, "token");
    parked.park(&actor("a"), &file("d2", b"db2")?).await?;
    assert!(parked.take(&actor("a")).unwrap().snapshot.is_none());
    Ok(())
}
