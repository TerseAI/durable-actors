use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use google_cloud_auth::credentials::{CacheableResource, Credentials};

use super::{CustomerSecrets, SecretStore};

/// Each project's secrets are one Secret Manager secret, whose latest version is a JSON object
/// of names and values.
pub(crate) struct GoogleSecretManager {
    project: String,
    secret_id: String,
    versions: Arc<dyn SecretVersions>,
}

impl GoogleSecretManager {
    /// `secret_id` names a project's secret, with `{project_id}` standing for the project.
    pub(crate) fn new(
        project: String,
        secret_id: String,
        versions: Arc<dyn SecretVersions>,
    ) -> Self {
        Self {
            project,
            secret_id,
            versions,
        }
    }
}

#[async_trait]
impl SecretStore for GoogleSecretManager {
    async fn resolve(&self, project_id: &str) -> Result<CustomerSecrets> {
        let secret = self.secret_id.replace("{project_id}", project_id);
        match self.versions.latest(&self.project, &secret).await? {
            Some(payload) => CustomerSecrets::from_json(&payload),
            None => Ok(CustomerSecrets::default()),
        }
    }
}

/// Reads the latest version of a Secret Manager secret; `None` when the secret doesn't exist.
#[async_trait]
pub(crate) trait SecretVersions: Send + Sync {
    async fn latest(&self, project: &str, secret: &str) -> Result<Option<Vec<u8>>>;
}

pub(crate) struct SecretManagerApi {
    http: reqwest::Client,
    credentials: Credentials,
}

impl SecretManagerApi {
    pub(crate) fn new() -> Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()?,
            credentials: google_cloud_auth::credentials::Builder::default().build()?,
        })
    }

    async fn authorization(&self) -> Result<reqwest::header::HeaderMap> {
        match self.credentials.headers(Default::default()).await? {
            CacheableResource::New { data, .. } => Ok(data),
            CacheableResource::NotModified => bail!("Google credentials returned no headers"),
        }
    }
}

#[async_trait]
impl SecretVersions for SecretManagerApi {
    async fn latest(&self, project: &str, secret: &str) -> Result<Option<Vec<u8>>> {
        use base64::{Engine, engine::general_purpose::STANDARD};
        let url = format!(
            "https://secretmanager.googleapis.com/v1/projects/{project}/secrets/{secret}/versions/latest:access"
        );
        let response = self
            .http
            .get(url)
            .headers(self.authorization().await?)
            .send()
            .await
            .context("read Secret Manager secret")?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let version: AccessedVersion = response
            .error_for_status()
            .context("read Secret Manager secret")?
            .json()
            .await
            .map_err(|_| anyhow!("Secret Manager reply is unreadable"))?;
        let payload = STANDARD
            .decode(version.payload.data)
            .map_err(|_| anyhow!("Secret Manager payload is not base64"))?;
        Ok(Some(payload))
    }
}

#[derive(serde::Deserialize)]
struct AccessedVersion {
    payload: Payload,
}

#[derive(serde::Deserialize)]
struct Payload {
    data: String,
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/secrets_google.rs"]
mod tests;
