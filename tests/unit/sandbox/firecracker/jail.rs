use std::time::Duration;

use nix::sys::socket::{
    AddressFamily, Backlog, SockFlag, SockType, UnixAddr, bind, listen, socket,
};

use super::until_accepting;

#[tokio::test]
async fn a_new_vmm_is_used_only_once_its_api_socket_accepts() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("api.sock");
    let socket = socket(
        AddressFamily::Unix,
        SockType::Stream,
        SockFlag::empty(),
        None,
    )?;
    bind(
        std::os::fd::AsRawFd::as_raw_fd(&socket),
        &UnixAddr::new(&path)?,
    )?;
    assert!(tokio::net::UnixStream::connect(&path).await.is_err());
    let mut vmm = tokio::process::Command::new("sleep")
        .arg("5")
        .kill_on_drop(true)
        .spawn()?;
    let listening = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        listen(&socket, Backlog::new(8)?)?;
        tokio::time::sleep(Duration::from_secs(1)).await;
        anyhow::Ok(())
    });
    until_accepting(&path, &mut vmm).await?;
    assert!(tokio::net::UnixStream::connect(&path).await.is_ok());
    listening.await??;
    Ok(())
}
