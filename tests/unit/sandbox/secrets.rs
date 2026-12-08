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
