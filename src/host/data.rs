use anyhow::{Result, bail, ensure};
use base64::Engine;
use rusqlite::{
    Connection, OpenFlags,
    hooks::{AuthAction, AuthContext, Authorization},
    types::ValueRef,
};
use serde::Serialize;
use serde_json::Value;
use std::{
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use super::actor_database::HostDatabase;

const MAX_ROWS: usize = 1_000;
const MAX_BYTES: usize = 4 << 20;
const MAX_QUERY_TIME: Duration = Duration::from_secs(10);

/// Queries and exports the actor's live database.
pub(crate) struct ActorData {
    database: Arc<HostDatabase>,
}

impl ActorData {
    pub(crate) fn new(database: Arc<HostDatabase>) -> Self {
        Self { database }
    }

    pub(crate) async fn query(&self, sql: String) -> Result<QueryResult> {
        let path = self.database.path().await?;
        tokio::task::spawn_blocking(move || query(&path, &sql)).await?
    }

    pub(crate) async fn export(&self, upload_url: &str) -> Result<u64> {
        export(&self.database.path().await?, upload_url).await
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    pub truncated: bool,
}

/// Runs one read-only statement on its own connection, which reads the last commit while actor
/// calls go on.
fn query(database: &Path, sql: &str) -> Result<QueryResult> {
    let connection = open(database)?;
    connection.authorizer(Some(read_only))?;
    let statement = match connection.prepare(sql) {
        Err(rusqlite::Error::MultipleStatement) => bail!("Data Studio runs one SQL statement"),
        prepared => prepared?,
    };
    ensure!(statement.readonly(), "Data Studio runs read-only SQL");
    read_rows(statement)
}

/// Uploads a copy of the last commit to a signed Cloud Storage URL and returns its size.
async fn export(database: &Path, upload_url: &str) -> Result<u64> {
    let directory = tempfile::tempdir()?;
    let output = directory.path().join("export.sqlite");
    let (source, target) = (database.to_owned(), output.clone());
    tokio::task::spawn_blocking(move || copy(&source, &target)).await??;
    let file = tokio::fs::File::open(&output).await?;
    let bytes = file.metadata().await?.len();
    reqwest::Client::new()
        .put(upload_url)
        .header(reqwest::header::CONTENT_LENGTH, bytes)
        .body(reqwest::Body::wrap_stream(
            tokio_util::io::ReaderStream::new(file),
        ))
        .send()
        .await?
        .error_for_status()?;
    Ok(bytes)
}

/// Writes a compacted copy of the last commit to `output`.
pub(crate) fn copy(database: &Path, output: &Path) -> Result<()> {
    let output = output
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("export path is not UTF-8"))?;
    open(database)?.execute("VACUUM INTO ?1", [output])?;
    Ok(())
}

fn open(database: &Path) -> Result<Connection> {
    let connection = Connection::open_with_flags(
        database,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    let started = Instant::now();
    connection.progress_handler(10_000, Some(move || started.elapsed() > MAX_QUERY_TIME))?;
    Ok(connection)
}

fn read_only(context: AuthContext<'_>) -> Authorization {
    match context.action {
        AuthAction::Attach { .. } | AuthAction::Detach { .. } => Authorization::Deny,
        AuthAction::Pragma { pragma_name, .. }
            if !crate::host::actor_database::READ_PRAGMAS
                .contains(&pragma_name.to_ascii_lowercase().as_str()) =>
        {
            Authorization::Deny
        }
        _ => Authorization::Allow,
    }
}

fn read_rows(mut statement: rusqlite::Statement<'_>) -> Result<QueryResult> {
    let columns = statement
        .column_names()
        .into_iter()
        .map(String::from)
        .collect::<Vec<_>>();
    let width = columns.len();
    let (mut rows, mut bytes) = (Vec::new(), 0);
    let mut query = statement.query([])?;
    while let Some(row) = query.next()? {
        if rows.len() == MAX_ROWS || bytes > MAX_BYTES {
            return Ok(QueryResult {
                columns,
                rows,
                truncated: true,
            });
        }
        let cells = (0..width)
            .map(|index| row.get_ref(index).map(cell))
            .collect::<rusqlite::Result<Vec<_>>>()?;
        bytes += cells.iter().map(cell_bytes).sum::<usize>();
        rows.push(cells);
    }
    Ok(QueryResult {
        columns,
        rows,
        truncated: false,
    })
}

fn cell(value: ValueRef<'_>) -> Value {
    match value {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(value) => value.into(),
        ValueRef::Real(value) => {
            serde_json::Number::from_f64(value).map_or(Value::Null, Value::Number)
        }
        ValueRef::Text(text) => String::from_utf8_lossy(text).into(),
        ValueRef::Blob(blob) => serde_json::json!({
            "blob": base64::engine::general_purpose::STANDARD.encode(blob)
        }),
    }
}

fn cell_bytes(value: &Value) -> usize {
    match value {
        Value::String(text) => text.len(),
        Value::Object(blob) => blob.get("blob").and_then(Value::as_str).map_or(0, str::len),
        _ => 8,
    }
}

#[cfg(test)]
#[path = "../../tests/unit/host/data.rs"]
mod tests;
