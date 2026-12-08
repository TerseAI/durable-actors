use super::*;
use crate::sandbox::secrets::tests::secrets;

#[tokio::test]
async fn a_project_reads_back_what_was_written_for_it_after_a_restart() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let first = secrets(serde_json::json!({"API_KEY": "first"}));
    SqliteSecrets::open(directory.path(), crate::sandbox::secrets::tests::key())
        .await?
        .put("team-a", &first)
        .await?;
    let store =
        SqliteSecrets::open(directory.path(), crate::sandbox::secrets::tests::key()).await?;
    assert_eq!(store.resolve("team-a").await?, first);
    assert!(store.resolve("team-b").await?.is_empty());
    store.delete("team-a").await?;
    assert!(store.resolve("team-a").await?.is_empty());
    Ok(())
}
