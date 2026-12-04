use super::*;

fn actor(actor_id: &str) -> ActorKey {
    ActorKey {
        project_id: "project".into(),
        actor_name: "Document".into(),
        actor_id: actor_id.into(),
    }
}

async fn with_each_store(test: impl AsyncFn(&dyn SessionRevocations) -> Result<()>) -> Result<()> {
    test(&MemorySessionRevocations::default()).await?;
    test(&SqliteSessionRevocations::open(":memory:".into()).await?).await?;
    crate::postgres::testing::with_postgres(async |database| {
        test(&PostgresSessionRevocations::new(PostgresDatabase::lazy(
            &database.url,
        )?))
        .await
    })
    .await
}

#[tokio::test]
async fn revocations_cover_their_subject_or_every_subject() -> Result<()> {
    with_each_store(async |store| {
        assert_eq!(store.revoked_before(&actor("doc"), "alice").await?, None);
        store.revoke(&actor("doc"), Some("alice"), 1_000).await?;
        assert_eq!(
            store.revoked_before(&actor("doc"), "alice").await?,
            Some(1_000)
        );
        assert_eq!(store.revoked_before(&actor("doc"), "bob").await?, None);
        assert_eq!(store.revoked_before(&actor("other"), "alice").await?, None);

        store.revoke(&actor("doc"), None, 1_010).await?;
        assert_eq!(
            store.revoked_before(&actor("doc"), "alice").await?,
            Some(1_010)
        );
        assert_eq!(
            store.revoked_before(&actor("doc"), "bob").await?,
            Some(1_010)
        );

        store.revoke(&actor("doc"), Some("alice"), 1_005).await?;
        assert_eq!(
            store.revoked_before(&actor("doc"), "alice").await?,
            Some(1_010)
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_later_revocation_drops_expired_records() -> Result<()> {
    with_each_store(async |store| {
        store.revoke(&actor("doc"), Some("alice"), 1_000).await?;
        store.revoke(&actor("other"), Some("bob"), 1_305).await?;
        assert_eq!(
            store.revoked_before(&actor("doc"), "alice").await?,
            Some(1_000)
        );
        store.revoke(&actor("other"), Some("bob"), 1_306).await?;
        assert_eq!(store.revoked_before(&actor("doc"), "alice").await?, None);
        Ok(())
    })
    .await
}

#[test]
fn the_boundary_follows_every_replica_clock() {
    assert_eq!(revocation_boundary(1_000_000), 1_001);
    assert_eq!(revocation_boundary(1_000_749), 1_001);
    assert_eq!(revocation_boundary(1_000_750), 1_002);
}
