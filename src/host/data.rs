use anyhow::{Result, bail, ensure};
use base64::Engine;
use rusqlite::{
    Connection, OpenFlags,
    hooks::{AuthAction, AuthContext, Authorization},
    limits::Limit,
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
// SQLite refuses to build or load a larger value, which bounds what one query allocates. Values
// stored above it can only be read in part, with substr().
const MAX_VALUE_BYTES: i32 = 64 << 20;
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
    let directory = crate::payload::temporary_directory()?;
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
    connection.set_limit(Limit::SQLITE_LIMIT_LENGTH, MAX_VALUE_BYTES)?;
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
        let values = (0..width)
            .map(|index| row.get_ref(index))
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let size = values.iter().map(value_bytes).sum::<usize>();
        ensure!(
            size <= MAX_BYTES,
            "a row is larger than 4 MiB; select fewer columns or part of a value, such as substr(value, 1, 1000)"
        );
        if rows.len() == MAX_ROWS || bytes + size > MAX_BYTES {
            return Ok(QueryResult {
                columns,
                rows,
                truncated: true,
            });
        }
        bytes += size;
        rows.push(values.into_iter().map(cell).collect());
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

/// A value's size once encoded as JSON, counting a BLOB as its base64 text.
fn value_bytes(value: &ValueRef<'_>) -> usize {
    match value {
        ValueRef::Text(text) => text.len(),
        ValueRef::Blob(blob) => blob.len().div_ceil(3) * 4,
        _ => 8,
    }
}

#[cfg(test)]
#[path = "../../tests/unit/host/data.rs"]
mod tests;
