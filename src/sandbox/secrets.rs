//! Secret delivery to actor hosts: the control plane resolves a project's secrets while the
//! actor's sandbox starts and sends them with the host's assignment.

use std::{collections::BTreeMap, sync::Arc};

use anyhow::{Result, anyhow, ensure};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

pub(crate) mod google;
mod key;
pub(crate) mod postgres;
pub(crate) mod sqlite;

pub(crate) use key::SecretKey;

const MAX_PROJECT_BYTES: usize = 64 * 1024;
const MAX_VALUE_BYTES: usize = 32 * 1024;
const RESERVED_PREFIXES: [&str; 5] = [
    "DURABLE_ACTORS_",
    "DURABLE_OBJECT_",
    "MODAL_",
    "LD_",
    "DYLD_",
];
const RESERVED_NAMES: [&str; 3] = ["NODE_OPTIONS", "NODE_PATH", "PATH"];

/// What a host's start asks for: the secrets its project's actor code reads.
#[async_trait]
pub(crate) trait SecretResolver: Send + Sync {
    async fn resolve(&self, project_id: &str) -> Result<CustomerSecrets>;
}

/// A project's secrets could not be read. The cause is logged where the read failed and is not
/// carried here: this is what the caller of a wake is told.
#[derive(Debug)]
pub(crate) struct SecretsUnavailable;

impl std::fmt::Display for SecretsUnavailable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("the project's secrets are unavailable; retry shortly")
    }
}

impl std::error::Error for SecretsUnavailable {}

/// Where projects' secrets are kept. A project without secrets resolves to an empty set.
#[async_trait]
pub(crate) trait SecretStore: Send + Sync {
    async fn resolve(&self, project_id: &str) -> Result<CustomerSecrets>;
}

/// A store the control plane writes itself.
#[async_trait]
pub(crate) trait SecretWriter: Send + Sync {
    async fn put(&self, project_id: &str, secrets: &CustomerSecrets) -> Result<()>;
    async fn delete(&self, project_id: &str) -> Result<()>;
}

pub(crate) struct NoSecrets;

#[async_trait]
impl SecretResolver for NoSecrets {
    async fn resolve(&self, _: &str) -> Result<CustomerSecrets> {
        Ok(CustomerSecrets::default())
    }
}

/// Reads every start's secrets from `store`, which holds the only copy outside a host.
pub(crate) struct StoredSecrets(pub(crate) Arc<dyn SecretStore>);

#[async_trait]
impl SecretResolver for StoredSecrets {
    async fn resolve(&self, project_id: &str) -> Result<CustomerSecrets> {
        let read = self.0.resolve(project_id).await;
        read.and_then(CustomerSecrets::deliverable)
            .map_err(|error| {
                tracing::warn!(
                    event = "secret_store_unavailable",
                    project_id,
                    error = %format!("{error:#}"),
                    "project secrets could not be read"
                );
                SecretsUnavailable.into()
            })
    }
}

/// A project's secrets: the environment variables its actor code reads.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub(crate) struct CustomerSecrets(BTreeMap<String, String>);

impl CustomerSecrets {
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// What a store accepts: well-formed names, none reserved, within the size limits.
    pub(crate) fn accepted(self) -> Result<Self> {
        for name in self.0.keys() {
            ensure!(
                well_formed(name),
                "secret names start with a letter or underscore and hold up to 255 letters, digits and underscores"
            );
            ensure!(
                !reserved(name),
                "secret {name} is reserved by the actor runtime"
            );
        }
        self.within_limits()
    }

    /// What a host receives: reserved names left out, within the size limits.
    pub(crate) fn deliverable(mut self) -> Result<Self> {
        self.0.retain(|name, _| !reserved(name));
        self.within_limits()
    }

    /// For a host process that hands its environment to its executor, as local hosts do.
    pub(crate) fn into_environment(self) -> BTreeMap<String, String> {
        self.0
    }

    pub(crate) fn to_json(&self) -> Vec<u8> {
        serde_json::to_vec(&self.0).expect("secrets are serializable")
    }

    /// The parser's own error can quote the text it rejects, so it is not passed on.
    pub(crate) fn from_json(json: &[u8]) -> Result<Self> {
        serde_json::from_slice(json)
            .map_err(|_| anyhow!("project secrets must be a JSON object of strings"))
    }

    fn within_limits(self) -> Result<Self> {
        let mut total = 0;
        for (name, value) in &self.0 {
            ensure!(
                value.len() <= MAX_VALUE_BYTES,
                "secret {name} exceeds {MAX_VALUE_BYTES} bytes"
            );
            total += name.len() + value.len();
        }
        ensure!(
            total <= MAX_PROJECT_BYTES,
            "a project's secrets exceed {MAX_PROJECT_BYTES} bytes"
        );
        Ok(self)
    }
}

impl std::fmt::Debug for CustomerSecrets {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_map()
            .entries(self.0.keys().map(|name| (name, "[redacted]")))
            .finish()
    }
}

fn well_formed(name: &str) -> bool {
    let starts = name
        .bytes()
        .next()
        .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_');
    starts
        && name.len() <= 255
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn reserved(name: &str) -> bool {
    RESERVED_NAMES.contains(&name)
        || RESERVED_PREFIXES
            .iter()
            .any(|prefix| name.starts_with(prefix))
}

#[cfg(test)]
#[path = "../../tests/unit/sandbox/secrets.rs"]
mod tests;
