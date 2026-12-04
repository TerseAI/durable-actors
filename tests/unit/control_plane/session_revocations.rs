use super::*;

#[tokio::test]
async fn revocations_cover_their_subject_or_every_subject_until_they_expire() -> Result<()> {
    let test = async |store: &dyn SessionRevocations| {
        let actor = |actor_id: &str| ActorKey {
            project_id: "project".into(),
            actor_name: "Document".into(),
            actor_id: actor_id.into(),
        };
        store.revoke(&actor("doc"), Some("alice"), 1_000).await?;
        assert_eq!(
            store.revoked_before_ms(&actor("doc"), "alice").await?,
            Some(1_000)
        );
        assert_eq!(store.revoked_before_ms(&actor("doc"), "bob").await?, None);
        assert_eq!(
            store.revoked_before_ms(&actor("other"), "alice").await?,
            None
        );
        store.revoke(&actor("doc"), None, 2_000).await?;
        assert_eq!(
            store.revoked_before_ms(&actor("doc"), "bob").await?,
            Some(2_000)
        );
        store.revoke(&actor("other"), None, 400_000).await?;
        assert_eq!(store.revoked_before_ms(&actor("doc"), "alice").await?, None);
        anyhow::Ok(())
    };
    test(&MemorySessionRevocations::default()).await?;
    crate::postgres::testing::with_postgres(async |database| {
        test(&PostgresSessionRevocations::new(PostgresDatabase::lazy(
            &database.url,
        )?))
        .await
    })
    .await
}
