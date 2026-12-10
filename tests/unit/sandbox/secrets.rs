use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

pub(crate) fn secrets(values: serde_json::Value) -> CustomerSecrets {
    serde_json::from_value(values).unwrap()
}

pub(crate) fn key() -> Arc<SecretKey> {
    Arc::new(SecretKey::new(&[7; 32]).unwrap())
}

#[derive(Default)]
struct Store {
    reads: AtomicUsize,
}

#[async_trait]
impl SecretStore for Store {
    async fn resolve(&self, project_id: &str) -> Result<CustomerSecrets> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        tokio::task::yield_now().await;
        Ok(match project_id {
            "denied" => anyhow::bail!("403 Forbidden for https://store.example/denied"),
            _ => secrets(serde_json::json!({"API_KEY": project_id, "PATH": "/customer"})),
        })
    }
}

#[tokio::test]
async fn a_revision_is_read_from_its_store_once() -> Result<()> {
    let store = Arc::new(Store::default());
    let resolver = CachedSecrets::new(
        store.clone(),
        Arc::new(cache::MemorySecretCache::default()),
        key(),
    );
    let revision = ["first".to_owned()];
    let together =
        futures_util::future::join_all((0..5).map(|_| resolver.resolve("team-a", &revision))).await;
    let missed = together.into_iter().next().unwrap()?;
    tokio::task::yield_now().await;
    assert_eq!(resolver.resolve("team-a", &revision).await?, missed);
    assert_eq!(missed, secrets(serde_json::json!({"API_KEY": "team-a"})));
    assert_eq!(store.reads.load(Ordering::SeqCst), 1);
    Ok(())
}

/// Holds the project's value; the first read takes the value it starts with and waits for `gate`.
#[derive(Default)]
struct Switching {
    value: Mutex<&'static str>,
    gate: tokio::sync::Notify,
    reads: AtomicUsize,
}

#[async_trait]
impl SecretStore for Switching {
    async fn resolve(&self, _: &str) -> Result<CustomerSecrets> {
        let value = *self.value.lock().unwrap();
        if self.reads.fetch_add(1, Ordering::SeqCst) == 0 {
            self.gate.notified().await;
        }
        Ok(secrets(serde_json::json!({"API_KEY": value})))
    }
}

#[async_trait]
impl SecretWriter for Switching {
    async fn put(&self, _: &str, _: &CustomerSecrets) -> Result<()> {
        *self.value.lock().unwrap() = "new";
        Ok(())
    }

    async fn delete(&self, _: &str) -> Result<()> {
        Ok(())
    }
}

fn switching() -> (Arc<Switching>, Arc<CachedSecrets>, AdvancingWriter) {
    let store = Arc::new(Switching::default());
    *store.value.lock().unwrap() = "old";
    let cache: Arc<dyn SecretCache> = Arc::new(cache::MemorySecretCache::default());
    let resolver = Arc::new(CachedSecrets::new(store.clone(), cache.clone(), key()));
    (store.clone(), resolver, AdvancingWriter::new(store, cache))
}

#[tokio::test]
async fn a_write_makes_the_next_wake_read_the_store_again() -> Result<()> {
    let (store, resolver, writer) = switching();
    let revision = ["first".to_owned()];
    store.gate.notify_one();
    resolver.resolve("team-a", &revision).await?;
    tokio::task::yield_now().await;
    writer.put("team-a", &CustomerSecrets::default()).await?;
    let read = resolver.resolve("team-a", &revision).await?;
    assert_eq!(read, secrets(serde_json::json!({"API_KEY": "new"})));
    assert_eq!(store.reads.load(Ordering::SeqCst), 2);
    Ok(())
}

#[tokio::test]
async fn a_read_that_began_before_a_write_does_not_cache_the_old_set_for_later_wakes() -> Result<()>
{
    let (store, resolver, writer) = switching();
    let revision = ["first".to_owned()];
    let early = tokio::spawn({
        let (resolver, revision) = (resolver.clone(), revision.clone());
        async move { resolver.resolve("team-a", &revision).await }
    });
    while store.reads.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    writer.put("team-a", &CustomerSecrets::default()).await?;
    store.gate.notify_one();
    assert_eq!(
        early.await??,
        secrets(serde_json::json!({"API_KEY": "old"}))
    );
    tokio::task::yield_now().await;
    let later = resolver.resolve("team-a", &revision).await?;
    assert_eq!(later, secrets(serde_json::json!({"API_KEY": "new"})));
    Ok(())
}

#[tokio::test]
async fn redis_counts_a_projects_writes() -> Result<()> {
    let Ok(url) = std::env::var("DURABLE_ACTORS_TEST_REDIS_URL") else {
        return Ok(());
    };
    let redis = crate::redis_client::Redis::connect(&crate::redis_client::RedisConfig {
        url,
        ca_cert: None,
    })?;
    let namespace = format!("test-secrets:{}", uuid::Uuid::new_v4());
    let cache = cache::RedisSecretCache::new(&redis, &namespace)?;
    assert_eq!(cache.generation("team-a").await?, 0);
    cache.advance("team-a").await?;
    assert_eq!(cache.generation("team-a").await?, 1);
    assert_eq!(cache.generation("team-b").await?, 0);
    Ok(())
}

#[tokio::test]
async fn an_unreadable_store_is_reported_without_its_cause() -> Result<()> {
    let error = StoredSecrets(Arc::new(Store::default()))
        .resolve("denied", &[])
        .await
        .unwrap_err();
    assert!(error.is::<SecretsUnavailable>());
    assert!(!format!("{error:#}").contains("store.example"));
    Ok(())
}

#[test]
fn reserved_names_are_rejected_when_stored_and_left_out_when_delivered() -> Result<()> {
    for name in [
        "DURABLE_ACTORS_HOST_TOKEN",
        "LD_PRELOAD",
        "NODE_OPTIONS",
        "PATH",
    ] {
        let values = secrets(serde_json::json!({name: "value", "API_KEY": "kept"}));
        assert!(values.clone().accepted().is_err(), "{name}");
        assert_eq!(
            values.deliverable()?,
            secrets(serde_json::json!({"API_KEY": "kept"}))
        );
    }
    Ok(())
}
