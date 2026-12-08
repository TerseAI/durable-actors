use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;

use super::{CustomerSecrets, SecretKey, SecretStore, SecretWriter};
use crate::postgres::PostgresDatabase;

/// Each project's secrets are one row, encrypted for that project alone.
pub(crate) struct PostgresSecrets {
    database: PostgresDatabase,
    key: Arc<SecretKey>,
}

impl PostgresSecrets {
    pub(crate) fn new(database: PostgresDatabase, key: Arc<SecretKey>) -> Self {
        Self { database, key }
    }
}

#[async_trait]
impl SecretStore for PostgresSecrets {
    async fn resolve(&self, project_id: &str) -> Result<CustomerSecrets> {
        let row = self
            .database
            .query_opt(
                "SELECT sealed FROM durable_actors_project_secrets WHERE project_id = $1",
                &[&project_id],
            )
            .await?;
        match row {
            Some(row) => CustomerSecrets::from_json(&self.key.open(project_id, row.get(0))?),
            None => Ok(CustomerSecrets::default()),
        }
    }
}

#[async_trait]
impl SecretWriter for PostgresSecrets {
    async fn put(&self, project_id: &str, secrets: &CustomerSecrets) -> Result<()> {
        let sealed = self.key.seal(project_id, secrets.to_json())?;
        self.database
            .execute(
                "INSERT INTO durable_actors_project_secrets (project_id, sealed) VALUES ($1, $2)
                 ON CONFLICT (project_id) DO UPDATE SET sealed = EXCLUDED.sealed, updated_at = now()",
                &[&project_id, &sealed],
            )
            .await?;
        Ok(())
    }

    async fn delete(&self, project_id: &str) -> Result<()> {
        self.database
            .execute(
                "DELETE FROM durable_actors_project_secrets WHERE project_id = $1",
                &[&project_id],
            )
            .await?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/secrets_postgres.rs"]
mod tests;
