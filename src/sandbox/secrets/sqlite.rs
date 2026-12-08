use std::{
    io::Write,
    path::{Path, PathBuf},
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
    /// Opens the store in `directory`, with the key in `key_file`, or else one created beside the
    /// store on first use.
    pub(crate) async fn open(directory: &Path, key_file: Option<&Path>) -> Result<Self> {
        let database = directory.join("secrets.sqlite3");
        let key_file = key_file.map_or_else(|| directory.join("secret-key"), Path::to_path_buf);
        let directory = directory.to_path_buf();
        let (connection, key) = tokio::task::spawn_blocking(move || {
            std::fs::create_dir_all(&directory)?;
            let connection = Connection::open(database).context("open secrets")?;
            connection.execute_batch(
                "CREATE TABLE IF NOT EXISTS project_secrets (project_id TEXT PRIMARY KEY, sealed BLOB NOT NULL)",
            )?;
            anyhow::Ok((connection, SecretKey::new(&local_key(key_file)?)?))
        })
        .await??;
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
            key: Arc::new(key),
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

fn local_key(path: PathBuf) -> Result<Vec<u8>> {
    if let Ok(key) = std::fs::read(&path) {
        return Ok(key);
    }
    let mut key = [0u8; 32];
    aws_lc_rs::rand::fill(&mut key).map_err(|_| anyhow::anyhow!("no randomness for a key"))?;
    let mut file = std::fs::OpenOptions::new();
    file.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut file, 0o600);
    file.open(&path)
        .and_then(|mut file| file.write_all(&key))
        .with_context(|| format!("create {}", path.display()))?;
    Ok(key.to_vec())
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
