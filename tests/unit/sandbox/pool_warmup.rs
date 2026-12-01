use super::*;
use crate::{
    control_plane::admin::{HostLaunchSpec, LocalAdminRegistry},
    postgres::testing::with_postgres,
};

#[tokio::test]
async fn replaced_image_spares_outlive_the_new_pool_warmup_and_grace() -> Result<()> {
    with_postgres(async |fixture| {
        let database = PostgresDatabase::connect(&fixture.url).await?;
        let pool = pool(database.clone(), 1);
        let registry = registry("im-new").await?;
        let old = publish(&pool, "im-old").await?;
        let builds = pool.reconcile(&registry).await?;
        assert_eq!(builds.len(), 1);
        assert!(!pool.serving_ready());
        assert!(pool.store.retiring().await?.is_empty());
        for build in builds {
            publish_build(&pool, build).await?;
        }
        pool.reconcile(&registry).await?;
        assert!(pool.serving_ready());
        assert!(pool.store.retiring().await?.is_empty());
        let after_grace = self::pool(database, 1);
        after_grace
            .warm_at
            .set(std::time::Instant::now().checked_sub(STALE_GRACE).unwrap())
            .unwrap();
        after_grace.reconcile(&registry).await?;
        assert_eq!(after_grace.store.retiring().await?, [old]);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn control_planes_wait_for_pools_that_replace_old_images() -> Result<()> {
    with_postgres(async |fixture| {
        let database = PostgresDatabase::connect(&fixture.url).await?;
        let pool = pool(database.clone(), 64);
        let registry = registry("im-new").await?;
        publish(&pool, "im-old").await?;
        pool.note_warmth(&registry).await?;
        assert!(!pool.serving_ready());
        publish(&pool, "im-new").await?;
        pool.note_warmth(&registry).await?;
        assert!(pool.serving_ready());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn control_planes_serve_from_a_drained_pool_outside_rollouts() -> Result<()> {
    with_postgres(async |fixture| {
        let pool = pool(PostgresDatabase::connect(&fixture.url).await?, 64);
        pool.note_warmth(&registry("im").await?).await?;
        assert!(pool.serving_ready());
        Ok(())
    })
    .await
}

fn pool(database: PostgresDatabase, fleet_maximum: u32) -> Arc<SparePool> {
    SparePool::new(
        database,
        Arc::new(crate::sandbox::testing::UnusedSandboxProvider),
        PoolConfig {
            otlp_endpoint: None,
            control_plane_url: None,
            kind: SpareKind::Actor,
            fleet_maximum,
            max_starting: 8,
            idle_ttl_seconds: 600,
            refill_interval: Duration::from_secs(1),
            retire_concurrency: 8,
            reap_interval: Duration::from_secs(30),
            pod_reap_interval: Duration::from_secs(1),
            regions: vec!["region".into()],
            tiers: vec![PoolTier {
                resources: ResourceLimits::default(),
                idle: 1,
            }],
        },
    )
}

async fn registry(image: &str) -> Result<LocalAdminRegistry> {
    let registry = LocalAdminRegistry::default();
    registry
        .register_test_deployment(&HostLaunchSpec {
            image_policy: Default::default(),
            organization_id: "org-test".into(),
            sandboxes: Default::default(),
            project_id: "project".into(),
            source: None,
            image_ref: image.into(),
            code_snapshot: Some(crate::sandbox::testing::code_artifact(1)),
            working_directory: "/customer".into(),
            actor_entrypoint: Some("actors.mjs".into()),
            secret_refs: vec![],
        })
        .await?;
    Ok(registry)
}

async fn publish(pool: &SparePool, image: &str) -> Result<SpareHandle> {
    let key = pool.key(image, "region", &ResourceLimits::default());
    let name = pool
        .store
        .replenish(&key, 1, &pool.config, 1)
        .await?
        .remove(0);
    let handle = spare(name, image);
    pool.store.publish(&key, &handle, 600).await?;
    Ok(handle)
}

async fn publish_build(pool: &SparePool, build: Build) -> Result<()> {
    let handle = spare(build.name, &build.target.image);
    pool.store.publish(&build.target.key, &handle, 600).await?;
    Ok(())
}

fn spare(name: String, image: &str) -> SpareHandle {
    SpareHandle {
        node: String::new(),
        name,
        resource_id: format!("sb-{image}"),
        route: "https://spare.test".into(),
        canonical_region: "region".into(),
        control_route: String::new(),
        control_token: String::new(),
    }
}
