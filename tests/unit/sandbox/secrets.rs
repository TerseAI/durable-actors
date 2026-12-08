use super::*;

pub(crate) fn secrets(values: serde_json::Value) -> CustomerSecrets {
    serde_json::from_value(values).unwrap()
}

pub(crate) fn key() -> Arc<SecretKey> {
    Arc::new(SecretKey::new(&[7; 32]).unwrap())
}

struct Store;

#[async_trait]
impl SecretStore for Store {
    async fn resolve(&self, project_id: &str) -> Result<CustomerSecrets> {
        Ok(match project_id {
            "denied" => anyhow::bail!("403 Forbidden for https://store.example/denied"),
            _ => secrets(serde_json::json!({"API_KEY": project_id, "PATH": "/customer"})),
        })
    }
}

#[tokio::test]
async fn a_start_reads_its_store_and_is_told_only_that_an_unreadable_one_failed() -> Result<()> {
    let resolver = StoredSecrets(Arc::new(Store));
    assert_eq!(
        resolver.resolve("team-a").await?,
        secrets(serde_json::json!({"API_KEY": "team-a"}))
    );
    let error = resolver.resolve("denied").await.unwrap_err();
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
