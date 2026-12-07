use super::*;
use std::sync::Mutex;

#[derive(Default)]
struct Versions {
    read: Mutex<Vec<(String, String)>>,
}

#[async_trait]
impl SecretVersions for Versions {
    async fn latest(&self, project: &str, secret: &str) -> Result<Option<Vec<u8>>> {
        self.read
            .lock()
            .unwrap()
            .push((project.into(), secret.into()));
        Ok(match secret {
            "project-team-a" => Some(br#"{"API_KEY":"first","REGION":"west"}"#.to_vec()),
            "project-broken" => Some(br#"{"API_KEY":7}"#.to_vec()),
            _ => None,
        })
    }
}

fn store(versions: &Arc<Versions>) -> GoogleSecretManager {
    GoogleSecretManager::new(
        "secrets-project".into(),
        "project-{project_id}".into(),
        versions.clone(),
    )
}

#[tokio::test]
async fn a_project_resolves_its_own_secret() -> Result<()> {
    let versions = Arc::new(Versions::default());
    let resolved = store(&versions).resolve("team-a").await?;
    assert_eq!(
        serde_json::to_value(&resolved)?,
        serde_json::json!({"API_KEY": "first", "REGION": "west"})
    );
    assert_eq!(
        *versions.read.lock().unwrap(),
        [("secrets-project".to_owned(), "project-team-a".to_owned())]
    );
    Ok(())
}

#[tokio::test]
async fn a_project_without_a_secret_has_none() -> Result<()> {
    let versions = Arc::new(Versions::default());
    assert!(store(&versions).resolve("team-b").await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn a_payload_that_is_not_an_object_of_strings_is_refused() {
    let versions = Arc::new(Versions::default());
    assert!(store(&versions).resolve("broken").await.is_err());
}
