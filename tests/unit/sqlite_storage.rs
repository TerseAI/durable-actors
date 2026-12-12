use super::*;
use crate::litestream::Litestream;

#[tokio::test]
async fn capture_restores_fields_and_user_tables_at_the_requested_commit() -> Result<()> {
    let replication = Arc::new(Litestream::default());
    let mut capture =
        SqliteCapture::new(CaptureDirectory::temporary()?, replication.clone(), None).await?;
    let db = rusqlite::Connection::open(capture.path())?;
    db.execute_batch(
        "BEGIN;
        INSERT INTO __terse_fields VALUES ('count','1');
        CREATE TABLE entries(value TEXT);
        INSERT INTO entries VALUES ('first');
        COMMIT;",
    )?;
    let first = replication.sync(&capture.path()).await?;
    db.execute_batch("BEGIN; UPDATE __terse_fields SET value='2'; INSERT INTO entries VALUES ('second'); COMMIT;")?;
    let second = replication.sync(&capture.path()).await?;
    assert!(second > first);
    let files = capture.capture(first).await?;
    let restored = SqliteCapture::restore(
        CaptureDirectory::temporary()?,
        replication.clone(),
        files.clone(),
        first,
        None,
        false,
    )
    .await?;
    let db = rusqlite::Connection::open(restored.path())?;
    assert_eq!(read_fields(&db)?, serde_json::json!({"count":1}));
    assert_eq!(
        db.query_row("SELECT count(*) FROM entries", [], |r| r.get::<_, i64>(0))?,
        1
    );
    let obsolete = capture
        .replica()
        .join("ltx/9")
        .join(format!("{:016x}-{first:016x}.ltx", 1));
    tokio::fs::create_dir_all(&obsolete).await?;
    let delta = capture.capture(second).await?;
    assert!(delta.iter().all(|file| file.first > first));
    let mut combined = files;
    combined.extend(delta);
    let restored = SqliteCapture::restore(
        CaptureDirectory::temporary()?,
        replication,
        combined,
        second,
        None,
        false,
    )
    .await?;
    let db = rusqlite::Connection::open(restored.path())?;
    assert_eq!(read_fields(&db)?, serde_json::json!({"count":2}));
    assert_eq!(
        db.query_row("SELECT count(*) FROM entries", [], |r| r.get::<_, i64>(0))?,
        2
    );
    Ok(())
}

#[tokio::test]
async fn missing_replication_files_cannot_be_acknowledged() -> Result<()> {
    let replication = Arc::new(Litestream::default());
    let mut capture =
        SqliteCapture::new(CaptureDirectory::temporary()?, replication.clone(), None).await?;
    let db = rusqlite::Connection::open(capture.path())?;
    db.execute("INSERT INTO __terse_fields VALUES ('count','1')", [])?;
    let position = replication.sync(&capture.path()).await?;
    let files = read_ltx_files(&capture.replica(), capture.published, 0, position).await?;
    tokio::fs::remove_file(files.last().unwrap().path(&capture.replica())).await?;
    assert!(capture.capture(position).await.is_err());
    Ok(())
}

#[tokio::test]
async fn resumed_restore_captures_the_next_write_as_a_delta() -> Result<()> {
    let replication = Arc::new(Litestream::default());
    let mut capture =
        SqliteCapture::new(CaptureDirectory::temporary()?, replication.clone(), None).await?;
    let db = rusqlite::Connection::open(capture.path())?;
    db.execute_batch(
        "CREATE TABLE entries(value BLOB);
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 64)
        INSERT INTO entries SELECT zeroblob(4000) FROM n;",
    )?;
    let first = replication.sync(&capture.path()).await?;
    let mut files = capture.capture(first).await?;
    let mut resumed = SqliteCapture::restore(
        CaptureDirectory::temporary()?,
        replication.clone(),
        files.clone(),
        first,
        None,
        true,
    )
    .await?;
    assert_eq!(resumed.txid(), first);
    let db = rusqlite::Connection::open(resumed.path())?;
    db.execute("INSERT INTO entries VALUES (x'01')", [])?;
    let second = replication.sync(&resumed.path()).await?;
    let delta = resumed.capture(second).await?;
    assert_eq!(delta.first().map(|file| file.first), Some(first + 1));
    let full: usize = files.iter().map(|file| file.data.len()).sum();
    assert!(delta.iter().map(|file| file.data.len()).sum::<usize>() * 8 < full);
    files.extend(delta);
    let restored = SqliteCapture::restore(
        CaptureDirectory::temporary()?,
        replication,
        files,
        second,
        None,
        false,
    )
    .await?;
    let db = rusqlite::Connection::open(restored.path())?;
    assert_eq!(
        db.query_row("SELECT count(*) FROM entries", [], |r| r.get::<_, i64>(0))?,
        65
    );
    Ok(())
}

#[tokio::test]
async fn a_closed_slot_database_reopens_in_place_and_resumes_its_history() -> Result<()> {
    let replication = Arc::new(Litestream::default());
    let slot = tempfile::tempdir()?;
    let directory = || CaptureDirectory::slot(slot.path().to_owned());
    let mut capture = SqliteCapture::new(directory()?, replication.clone(), None).await?;
    assert!(capture.in_slot());
    let db = rusqlite::Connection::open(capture.path())?;
    db.execute_batch(
        "CREATE TABLE entries(value BLOB);
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 64)
        INSERT INTO entries SELECT zeroblob(4000) FROM n;",
    )?;
    let first = replication.sync(&capture.path()).await?;
    let mut files = capture.capture(first).await?;
    drop(db);
    let path = capture.path();
    let inode = std::os::unix::fs::MetadataExt::ino(&std::fs::metadata(&path)?);
    capture.close().await?;
    assert_eq!(
        std::fs::read_dir(slot.path())?.count(),
        1,
        "only the database file is left"
    );

    let mut reopened =
        SqliteCapture::reopen(directory()?, replication.clone(), first, None, true, None).await?;
    assert_eq!(
        std::os::unix::fs::MetadataExt::ino(&std::fs::metadata(&path)?),
        inode
    );
    let db = rusqlite::Connection::open(reopened.path())?;
    db.execute("INSERT INTO entries VALUES (x'01')", [])?;
    let second = replication.sync(&reopened.path()).await?;
    let delta = reopened.capture(second).await?;
    assert_eq!(delta.first().map(|file| file.first), Some(first + 1));
    files.extend(delta);
    let restored = SqliteCapture::restore(
        CaptureDirectory::temporary()?,
        replication,
        files,
        second,
        None,
        false,
    )
    .await?;
    let db = rusqlite::Connection::open(restored.path())?;
    assert_eq!(
        db.query_row("SELECT count(*) FROM entries", [], |r| r.get::<_, i64>(0))?,
        65
    );
    Ok(())
}

#[tokio::test]
async fn a_reopened_file_gets_no_checkpoint_until_its_copy_is_done() -> Result<()> {
    let replication = Arc::new(Litestream::default());
    let slot = tempfile::tempdir()?;
    let directory = || CaptureDirectory::slot(slot.path().to_owned());
    let capture = SqliteCapture::new(directory()?, replication.clone(), None).await?;
    let db = rusqlite::Connection::open(capture.path())?;
    db.execute_batch("CREATE TABLE entries(value BLOB); INSERT INTO entries VALUES (x'01');")?;
    let first = replication.sync(&capture.path()).await?;
    drop(db);
    let path = capture.path();
    capture.close().await?;
    let parked = std::fs::read(&path)?;

    let (finish_copy, copy) = tokio::sync::oneshot::channel::<()>();
    let copied = Box::pin(async move {
        let _ = copy.await;
    });
    let reopened = SqliteCapture::reopen(
        directory()?,
        replication.clone(),
        first,
        None,
        true,
        Some(copied),
    )
    .await?;
    let db = rusqlite::Connection::open(reopened.path())?;
    db.execute_batch(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000)
        INSERT INTO entries SELECT zeroblob(4000) FROM n;",
    )?;
    // Past Litestream's 1000-page threshold, so this sync tries a checkpoint.
    replication.sync(&reopened.path()).await?;
    db.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |_| Ok(()))?;
    assert_eq!(std::fs::read(&path)?, parked);
    drop(db);

    let mut closing = std::pin::pin!(reopened.close());
    let waiting = Duration::from_millis(100);
    assert!(tokio::time::timeout(waiting, &mut closing).await.is_err());
    let _ = finish_copy.send(());
    closing.await?;
    assert_ne!(std::fs::read(&path)?, parked);
    Ok(())
}

#[tokio::test]
async fn a_copy_held_at_one_commit_takes_the_later_history_by_page() -> Result<()> {
    let replication = Arc::new(Litestream::default());
    let mut capture =
        SqliteCapture::new(CaptureDirectory::temporary()?, replication.clone(), None).await?;
    let db = rusqlite::Connection::open(capture.path())?;
    db.execute_batch(
        "CREATE TABLE entries(id INTEGER PRIMARY KEY, body BLOB);
        INSERT INTO entries(body) WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200) SELECT randomblob(3000) FROM n;
        DELETE FROM entries WHERE id % 5 = 0;",
    )?;
    let held_at = replication.sync(&capture.path()).await?;
    capture.capture(held_at).await?;
    let reader = read_at_head(&capture.path())?;
    db.execute_batch(
        "UPDATE entries SET body = randomblob(3000) WHERE id % 3 = 0;
        INSERT INTO entries(body) WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100) SELECT randomblob(5000) FROM n;
        DELETE FROM entries WHERE id % 7 = 0;",
    )?;
    let head = replication.sync(&capture.path()).await?;
    let directory = tempfile::tempdir()?;
    let copy = copy_database(reader, directory.path())?;
    let at_hold = rusqlite::Connection::open(&copy)?;
    assert_eq!(
        at_hold.query_row("SELECT count(*) FROM entries", [], |r| r.get::<_, i64>(0))?,
        160
    );
    drop(at_hold);

    let later = capture.capture(head).await?;
    super::super::apply::apply(&copy, Some(held_at), later, head)?;
    let restored = rusqlite::Connection::open(&copy)?;
    let digest = |db: &rusqlite::Connection| {
        db.query_row(
            "SELECT count(*), sum(length(body)), group_concat(hex(substr(body, 1, 8))) FROM entries",
            [],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, String>(2)?)),
        )
    };
    assert_eq!(digest(&restored)?, digest(&db)?);
    assert_eq!(
        restored.query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))?,
        "ok"
    );
    Ok(())
}
