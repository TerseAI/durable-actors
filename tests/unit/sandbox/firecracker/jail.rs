use serde_json::json;
use tokio::net::UnixListener;

use super::*;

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
    let jail = Jail::placeholder(directory.path(), "vm1", 1);
    std::fs::create_dir_all(&jail.root)?;
    let data = "a".repeat(2 * MAX_GUEST_REPLY as usize);
    guest_replying(&jail, format!("{}\n", json!({"ok": true, "data": data})))?;

    let read = jail
        .guest(json!({"op": "read", "path": "main.mjs"}))
        .await?;
    assert_eq!(read["data"].as_str().map(str::len), Some(data.len()));
    assert!(jail.guest(json!({"op": "usage"})).await.is_err());
    Ok(())
}
