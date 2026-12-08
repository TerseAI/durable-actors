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
