use serde_json::json;
use tokio::net::UnixListener;

use super::*;

fn jail(root: &Path) -> Jail {
    Jail {
        id: "vm1".into(),
        root: root.into(),
        uid: FIRST_UID + 1,
    }
}

fn mode(path: &Path) -> u32 {
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

/// An image the node shares between VMs, as a VM's user finds it.
fn shared_image(directory: &Path) -> Result<PathBuf> {
    let image = directory.join("rootfs.ext4");
    std::fs::write(&image, "shared")?;
    std::fs::set_permissions(&image, PermissionsExt::from_mode(0o444))?;
    Ok(image)
}

#[tokio::test]
async fn a_link_or_pipe_in_place_of_a_disk_is_not_adopted() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let jail = jail(&directory.path().join("root"));
    std::fs::create_dir(&jail.root)?;
    let image = shared_image(directory.path())?;
    let disk = directory.path().join("slot.img");

    std::os::unix::fs::symlink(&image, &disk)?;
    assert!(jail.adopt(&disk, "slot.img").await.is_err());
    std::fs::remove_file(&disk)?;
    std::fs::hard_link(&image, &disk)?;
    assert!(jail.adopt(&disk, "slot.img").await.is_err());
    std::fs::remove_file(&disk)?;
    nix::unistd::mkfifo(&disk, nix::sys::stat::Mode::S_IRWXU)?;
    assert!(jail.adopt(&disk, "slot.img").await.is_err());

    assert!(!jail.path("slot.img").exists());
    assert_eq!(mode(&image), 0o444);
    assert_eq!(std::fs::read(&image)?, b"shared");
    Ok(())
}

/// Answers each connection as Firecracker and a guest's init would, with `reply` whatever is asked.
fn guest_replying(jail: &Jail, reply: String) -> Result<()> {
    let listener = UnixListener::bind(jail.path("vsock"))?;
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let mut stream = BufReader::new(stream);
            let mut line = String::new();
            let _ = stream.read_line(&mut line).await;
            let _ = stream.get_mut().write_all(b"OK 1024\n").await;
            let _ = stream.read_line(&mut line).await;
            let _ = stream.get_mut().write_all(reply.as_bytes()).await;
        }
    });
    Ok(())
}

#[tokio::test]
async fn only_a_reply_with_code_may_be_large() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let jail = jail(directory.path());
    let data = "a".repeat(2 * MAX_GUEST_REPLY as usize);
    guest_replying(&jail, format!("{}\n", json!({"ok": true, "data": data})))?;

    let read = jail
        .guest(json!({"op": "read", "path": "main.mjs"}))
        .await?;
    assert_eq!(read["data"].as_str().map(str::len), Some(data.len()));
    let usage = jail.guest(json!({"op": "usage"})).await.unwrap_err();
    assert!(usage.to_string().contains("over its cap"), "{usage:#}");
    Ok(())
}

#[test]
fn a_vms_cpu_share_follows_its_request_and_one_without_gets_the_least() {
    assert_eq!(cpu_weight(0), IDLE_CPU_WEIGHT);
    assert_eq!(cpu_weight(125), 125);
    assert_eq!(cpu_weight(1000), 4 * cpu_weight(250));
    assert_eq!(cpu_weight(4000), 4000);
    assert_eq!(cpu_weight(64_000), 10_000);
}

#[test]
fn a_cpu_limit_is_a_quota_of_each_100_ms_for_all_the_vms_threads() {
    assert_eq!(cpu_max(Some(125)), "12500 100000");
    assert_eq!(cpu_max(Some(4000)), "400000 100000");
    assert_eq!(cpu_max(None), "max 100000");
}

#[cfg(target_os = "linux")]
mod sockets {
    use std::os::unix::fs::{MetadataExt, symlink};

    use super::*;

    /// Two VMs' chroots under one directory, the second with a guest that answers.
    fn two_jails(directory: &Path) -> Result<(Jail, Jail)> {
        let (ours, theirs) = (directory.join("ours"), directory.join("theirs"));
        for root in [&ours, &theirs] {
            std::fs::create_dir_all(root.join("run"))?;
        }
        Ok((jail(&ours), jail(&theirs)))
    }

    #[tokio::test]
    async fn a_link_to_another_vms_socket_is_not_connected_to() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let (ours, theirs) = two_jails(directory.path())?;
        guest_replying(&theirs, format!("{}\n", json!({"ok": true})))?;
        theirs.guest(json!({"op": "usage"})).await?;

        symlink(theirs.path("vsock"), ours.path("vsock"))?;

        assert!(ours.guest(json!({"op": "stop"})).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn a_directory_swapped_for_a_link_is_not_entered() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let (ours, theirs) = two_jails(directory.path())?;
        let _api = UnixListener::bind(theirs.path("run/firecracker.socket"))?;
        assert!(ours.connect("run/firecracker.socket").await.is_err());
        theirs.connect("run/firecracker.socket").await?;

        std::fs::remove_dir(ours.path("run"))?;
        symlink(theirs.path("run"), ours.path("run"))?;

        assert!(ours.connect("run/firecracker.socket").await.is_err());
        assert!(
            ours.connect("../theirs/run/firecracker.socket")
                .await
                .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_shared_image_left_under_a_sockets_name_is_not_given_away() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let (ours, _) = two_jails(directory.path())?;
        let image = shared_image(directory.path())?;
        let owner = std::fs::metadata(&image)?.uid();

        std::fs::hard_link(&image, ours.path("vsock_9001"))?;
        assert!(ours.give("vsock_9001").is_err());
        std::fs::remove_file(ours.path("vsock_9001"))?;
        symlink(&image, ours.path("vsock_9001"))?;
        assert!(ours.give("vsock_9001").is_err());

        assert_eq!(std::fs::metadata(&image)?.uid(), owner);
        Ok(())
    }

    #[tokio::test]
    async fn a_socket_the_agent_bound_is_given_to_the_vms_user() -> Result<()> {
        if !nix::unistd::geteuid().is_root() {
            return Ok(());
        }
        let directory = tempfile::tempdir()?;
        let (ours, _) = two_jails(directory.path())?;
        let _listener = UnixListener::bind(ours.path("vsock_9001"))?;

        ours.give("vsock_9001")?;

        assert_eq!(
            std::fs::metadata(ours.path("vsock_9001"))?.uid(),
            FIRST_UID + 1
        );
        Ok(())
    }
}
