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

/// An image the node shares between VMs, as a VM's user finds it, last written an hour ago.
fn shared_image(directory: &Path) -> Result<(PathBuf, SystemTime)> {
    let image = directory.join("rootfs.ext4");
    std::fs::write(&image, "shared")?;
    let written = File::options().write(true).open(&image)?;
    written.set_modified(SystemTime::now() - HOUR)?;
    let written = written.metadata()?.modified()?;
    Ok((image, written))
}

fn assert_untouched(image: &Path, written: SystemTime) -> Result<()> {
    assert_eq!(std::fs::read(image)?, b"shared");
    assert_eq!(std::fs::metadata(image)?.modified()?, written);
    Ok(())
}

#[tokio::test]
async fn a_link_or_pipe_left_as_the_disk_is_not_parked() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let parked = ParkedDatabases::new(directory.path().join("parked"), 72 * HOUR, 0.8);
    let (image, written) = shared_image(directory.path())?;
    let disk = directory.path().join("slot.img");

    std::os::unix::fs::symlink(&image, &disk)?;
    parked.park(&actor("a"), &disk).await?;
    assert!(!parked.path(&actor("a")).exists());
    assert!(parked.take(&actor("a")).is_none());
    assert_untouched(&image, written)?;

    nix::unistd::mkfifo(&disk, nix::sys::stat::Mode::S_IRWXU)?;
    parked.park(&actor("a"), &disk).await?;
    assert!(!parked.path(&actor("a")).exists());
    Ok(())
}

#[tokio::test]
async fn a_link_parked_earlier_is_not_taken() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let parked = ParkedDatabases::new(directory.path().join("parked"), 72 * HOUR, 0.8);
    let (image, written) = shared_image(directory.path())?;
    std::fs::create_dir_all(parked.path(&actor("a")))?;
    std::os::unix::fs::symlink(&image, parked.path(&actor("a")).join(DISK))?;

    assert!(parked.take(&actor("a")).is_none());
    assert_untouched(&image, written)
}

#[tokio::test]
async fn a_parked_disk_is_the_agents_alone() -> Result<()> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let directory = tempfile::tempdir()?;
    let parked = ParkedDatabases::new(directory.path().join("parked"), 72 * HOUR, 0.8);
    let disk = directory.path().join("slot.img");
    std::fs::write(&disk, b"db")?;
    std::fs::set_permissions(&disk, PermissionsExt::from_mode(0o666))?;
    if nix::unistd::geteuid().is_root() {
        std::os::unix::fs::chown(&disk, Some(100_001), Some(100_001))?;
    }

    parked.park(&actor("a"), &disk).await?;

    let kept = std::fs::metadata(parked.take(&actor("a")).unwrap())?;
    assert_eq!(kept.permissions().mode() & 0o777, 0o600);
    assert_eq!(kept.uid(), nix::unistd::geteuid().as_raw());
    Ok(())
}
