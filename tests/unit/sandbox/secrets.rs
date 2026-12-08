use super::cache::MemorySecretCache;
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
        Ok(match project_id {
            "empty" => CustomerSecrets::default(),
            "denied" => anyhow::bail!("403 Forbidden for https://store.example/denied"),
            _ => secrets(serde_json::json!({"API_KEY": project_id, "PATH": "/customer"})),
        })
    }
}

struct BrokenCache;

#[async_trait]
impl SecretCache for BrokenCache {
    async fn get(&self, _: &str) -> Result<Option<Vec<u8>>> {
        anyhow::bail!("Redis did not answer")
    }
    async fn put(&self, _: &str, _: Vec<u8>) -> Result<()> {
        anyhow::bail!("Redis did not answer")
    }
}

fn cached(store: &Arc<Store>, cache: Arc<dyn SecretCache>) -> CachedSecrets {
    CachedSecrets::new(store.clone(), cache, key())
}

/// Lets the write that follows a miss reach the cache.
async fn resolve(
    resolver: &CachedSecrets,
    project: &str,
    revision: &[&str],
) -> Result<CustomerSecrets> {
    let revision: Vec<String> = revision.iter().map(|part| part.to_string()).collect();
    let resolved = resolver.resolve(project, &revision).await;
    tokio::task::yield_now().await;
    resolved
}

#[tokio::test]
async fn a_revision_is_read_from_its_store_once() -> Result<()> {
    let store = Arc::new(Store::default());
    let resolver = cached(&store, Arc::new(MemorySecretCache::default()));
    let missed = resolve(&resolver, "team-a", &["first"]).await?;
    let hit = resolve(&resolver, "team-a", &["first"]).await?;
    assert_eq!(missed, secrets(serde_json::json!({"API_KEY": "team-a"})));
    assert_eq!(hit, missed);
    assert_eq!(store.reads.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn a_new_revision_or_another_project_reads_the_store() -> Result<()> {
    let store = Arc::new(Store::default());
    let resolver = cached(&store, Arc::new(MemorySecretCache::default()));
    resolve(&resolver, "team-a", &["first"]).await?;
    resolve(&resolver, "team-a", &["second"]).await?;
    let other = resolve(&resolver, "team-b", &["first"]).await?;
    assert_eq!(other, secrets(serde_json::json!({"API_KEY": "team-b"})));
    assert_eq!(store.reads.load(Ordering::SeqCst), 3);
    Ok(())
}

#[tokio::test]
async fn a_project_without_secrets_is_cached() -> Result<()> {
    let store = Arc::new(Store::default());
    let resolver = cached(&store, Arc::new(MemorySecretCache::default()));
    assert!(resolve(&resolver, "empty", &[]).await?.is_empty());
    assert!(resolve(&resolver, "empty", &[]).await?.is_empty());
    assert_eq!(store.reads.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn a_failing_cache_falls_through_to_the_store() -> Result<()> {
    let store = Arc::new(Store::default());
    let resolver = cached(&store, Arc::new(BrokenCache));
    for _ in 0..2 {
        let resolved = resolve(&resolver, "team-a", &["first"]).await?;
        assert_eq!(resolved, secrets(serde_json::json!({"API_KEY": "team-a"})));
    }
    assert_eq!(store.reads.load(Ordering::SeqCst), 2);
    Ok(())
}

#[tokio::test]
async fn an_entry_that_does_not_decrypt_falls_through_to_the_store() -> Result<()> {
    let store = Arc::new(Store::default());
    let cache = Arc::new(MemorySecretCache::default());
    let entry = cache_entry("team-a", &["first".into()]);
    cache.put(&entry, b"not ciphertext".to_vec()).await?;
    let resolver = cached(&store, cache.clone());
    let resolved = resolve(&resolver, "team-a", &["first"]).await?;
    assert_eq!(resolved, secrets(serde_json::json!({"API_KEY": "team-a"})));
    assert_eq!(store.reads.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn a_failed_read_is_remembered_instead_of_read_again() -> Result<()> {
    let store = Arc::new(Store::default());
    let resolver = cached(&store, Arc::new(MemorySecretCache::default()));
    assert!(resolver.check("denied", &["first".into()]).is_ok());

    for _ in 0..2 {
        let error = resolve(&resolver, "denied", &["first"]).await.unwrap_err();
        assert!(error.is::<SecretsUnavailable>());
        assert!(!format!("{error:#}").contains("store.example"));
    }

    assert_eq!(store.reads.load(Ordering::SeqCst), 1);
    assert!(resolver.check("denied", &["first".into()]).is_err());
    assert!(resolve(&resolver, "team-a", &["first"]).await.is_ok());
    Ok(())
}

#[tokio::test]
async fn cached_entries_hold_no_plaintext() -> Result<()> {
    let store = Arc::new(Store::default());
    let cache = Arc::new(MemorySecretCache::default());
    resolve(&cached(&store, cache.clone()), "team-a", &["first"]).await?;
    let sealed = cache
        .get(&cache_entry("team-a", &["first".into()]))
        .await?
        .unwrap();
    assert!(!String::from_utf8_lossy(&sealed).contains("team-a"));
    Ok(())
}

#[test]
fn sealed_secrets_open_only_in_their_own_context() -> Result<()> {
    let sealed = key().seal("team-a", b"value".to_vec())?;
    assert_eq!(key().open("team-a", sealed.clone())?, b"value");
    assert!(key().open("team-b", sealed.clone()).is_err());
    assert!(SecretKey::new(&[8; 32])?.open("team-a", sealed).is_err());
    assert!(SecretKey::new(&[7; 31]).is_err());
    Ok(())
}

#[test]
fn reserved_names_are_rejected_when_stored_and_left_out_when_delivered() -> Result<()> {
    for name in [
        "DURABLE_ACTORS_HOST_TOKEN",
        "DURABLE_OBJECT_ID",
        "MODAL_TOKEN",
        "LD_PRELOAD",
        "DYLD_INSERT_LIBRARIES",
        "NODE_OPTIONS",
        "NODE_PATH",
        "PATH",
    ] {
        let values = secrets(serde_json::json!({name: "value", "API_KEY": "kept"}));
        let error = values.clone().accepted().unwrap_err().to_string();
        assert!(error.contains("reserved"), "{name}: {error}");
        assert_eq!(
            values.deliverable()?,
            secrets(serde_json::json!({"API_KEY": "kept"}))
        );
    }
    for name in ["", "1ST", "WITH-DASH", "WITH=EQUALS"] {
        assert!(
            secrets(serde_json::json!({name: "value"}))
                .accepted()
                .is_err()
        );
    }
    assert!(
        secrets(serde_json::json!({"API_KEY": "v", "lower_case": "v"}))
            .accepted()
            .is_ok()
    );
    Ok(())
}

#[test]
fn values_and_projects_have_size_limits() {
    let value = |bytes: usize| "v".repeat(bytes);
    let within = secrets(serde_json::json!({"A": value(MAX_VALUE_BYTES), "B": value(1024)}));
    assert!(within.clone().accepted().is_ok());
    assert!(within.deliverable().is_ok());
    let large_value = secrets(serde_json::json!({"A": value(MAX_VALUE_BYTES + 1)}));
    assert!(large_value.clone().accepted().is_err());
    assert!(large_value.deliverable().is_err());
    let large_project = secrets(serde_json::json!({
        "A": value(MAX_VALUE_BYTES), "B": value(MAX_VALUE_BYTES), "C": value(1)
    }));
    assert!(large_project.clone().accepted().is_err());
    assert!(large_project.deliverable().is_err());
}

#[test]
fn debug_output_and_parse_errors_show_no_values() {
    let values = secrets(serde_json::json!({"API_KEY": "hunter2"}));
    let shown = format!("{values:?}");
    assert!(shown.contains("API_KEY"));
    assert!(!shown.contains("hunter2"));
    let error = CustomerSecrets::from_json(br#"{"API_KEY": ["hunter2"]}"#).unwrap_err();
    assert!(!format!("{error:#}").contains("hunter2"));
}
