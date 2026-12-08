use std::{
    path::Path,
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result};
use async_trait::async_trait;
use rusqlite::{Connection, OptionalExtension, params};

use super::{CustomerSecrets, SecretKey, SecretStore, SecretWriter};

/// The default store: each project's secrets are one row in a file in the data directory,
/// encrypted for that project alone.
pub(crate) struct SqliteSecrets {
    connection: Arc<Mutex<Connection>>,
    key: Arc<SecretKey>,
}

impl SqliteSecrets {
    /// Opens the store in `directory`, creating it on first use.
    pub(crate) async fn open(directory: &Path, key: Arc<SecretKey>) -> Result<Self> {
        let directory = directory.to_path_buf();
        let connection = tokio::task::spawn_blocking(move || {
            std::fs::create_dir_all(&directory)?;
            let connection =
                Connection::open(directory.join("secrets.sqlite3")).context("open secrets")?;
            connection.execute_batch(
                "CREATE TABLE IF NOT EXISTS project_secrets (project_id TEXT PRIMARY KEY, sealed BLOB NOT NULL)",
            )?;
            anyhow::Ok(connection)
        })
        .await??;
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
            key,
        })
    }

    async fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let connection = self.connection.clone();
        tokio::task::spawn_blocking(move || operation(&connection.lock().unwrap())).await?
    }
}

#[async_trait]
impl SecretStore for SqliteSecrets {
    async fn resolve(&self, project_id: &str) -> Result<CustomerSecrets> {
        let project = project_id.to_owned();
        let sealed = self
            .run(move |connection| {
                Ok(connection
                    .query_row(
                        "SELECT sealed FROM project_secrets WHERE project_id = ?1",
                        [&project],
                        |row| row.get::<_, Vec<u8>>(0),
                    )
                    .optional()?)
            })
            .await?;
        match sealed {
            Some(sealed) => CustomerSecrets::from_json(&self.key.open(project_id, sealed)?),
            None => Ok(CustomerSecrets::default()),
        }
    }
}

#[async_trait]
impl SecretWriter for SqliteSecrets {
    async fn put(&self, project_id: &str, secrets: &CustomerSecrets) -> Result<()> {
        let sealed = self.key.seal(project_id, secrets.to_json())?;
        let project = project_id.to_owned();
        self.run(move |connection| {
            connection.execute(
                "INSERT INTO project_secrets (project_id, sealed) VALUES (?1, ?2)
                 ON CONFLICT (project_id) DO UPDATE SET sealed = excluded.sealed",
                params![project, sealed],
            )?;
            Ok(())
        })
        .await
    }

    async fn delete(&self, project_id: &str) -> Result<()> {
        let project = project_id.to_owned();
        self.run(move |connection| {
            connection.execute(
                "DELETE FROM project_secrets WHERE project_id = ?1",
                [project],
            )?;
            Ok(())
        })
        .await
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/secrets_sqlite.rs"]
mod tests;
