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
    assert_eq!(std::fs::read(taken)?, b"db");
    Ok(())
}
