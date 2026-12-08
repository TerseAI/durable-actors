use super::*;
use crate::{
    postgres::testing::with_postgres,
    sandbox::secrets::tests::{key, secrets},
};

#[tokio::test]
async fn a_project_reads_back_what_was_written_for_it() -> Result<()> {
    with_postgres(async |database| {
        let store = PostgresSecrets::new(PostgresDatabase::connect(&database.url).await?, key());
        assert!(store.resolve("team-a").await?.is_empty());
        let first = secrets(serde_json::json!({"API_KEY": "first"}));
        store.put("team-a", &first).await?;
        assert_eq!(store.resolve("team-a").await?, first);
        assert!(store.resolve("team-b").await?.is_empty());
        let rotated = secrets(serde_json::json!({"API_KEY": "rotated", "REGION": "west"}));
        store.put("team-a", &rotated).await?;
        assert_eq!(store.resolve("team-a").await?, rotated);
        store.delete("team-a").await?;
        assert!(store.resolve("team-a").await?.is_empty());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_row_decrypts_only_for_its_own_project() -> Result<()> {
    with_postgres(async |database| {
        let store = PostgresSecrets::new(PostgresDatabase::connect(&database.url).await?, key());
        store
            .put("team-a", &secrets(serde_json::json!({"API_KEY": "first"})))
            .await?;
        let client = database.pool.get().await?;
        let sealed: Vec<u8> = client
            .query_one("SELECT sealed FROM durable_actors_project_secrets", &[])
            .await?
            .get(0);
        assert!(!String::from_utf8_lossy(&sealed).contains("first"));
        client
            .execute(
                "UPDATE durable_actors_project_secrets SET project_id = 'team-b'",
                &[],
            )
            .await?;
        assert!(store.resolve("team-b").await.is_err());
        Ok(())
    })
    .await
}
