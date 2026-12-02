use super::*;

fn database() -> (tempfile::TempDir, std::path::PathBuf) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("actor.sqlite");
    let connection = Connection::open(&path).unwrap();
    connection
        .execute_batch(
            "PRAGMA journal_mode = WAL;
            CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, data BLOB);
            INSERT INTO items VALUES (1, 'one', x'0102'), (2, 'two', NULL);",
        )
        .unwrap();
    (directory, path)
}

#[test]
fn reads_rows_as_json() {
    let (_directory, path) = database();
    let result = query(&path, "SELECT id, name, data FROM items ORDER BY id").unwrap();
    assert_eq!(result.columns, ["id", "name", "data"]);
    assert_eq!(
        result.rows,
        [
            vec![1.into(), "one".into(), serde_json::json!({"blob": "AQI="})],
            vec![2.into(), "two".into(), Value::Null],
        ]
    );
    assert!(!result.truncated);
}

#[test]
fn bounds_what_a_query_holds() {
    let (_directory, path) = database();
    let huge = query(&path, "SELECT zeroblob(100000000)").unwrap_err();
    assert!(huge.to_string().contains("too big"), "{huge}");
    let wide = query(&path, "SELECT randomblob(5000000)").unwrap_err();
    assert!(wide.to_string().contains("larger than 4 MiB"), "{wide}");
    let capped = query(
        &path,
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 10) \
         SELECT randomblob(1000000) FROM n",
    )
    .unwrap();
    assert_eq!(capped.rows.len(), 3);
    assert!(capped.truncated);
}

#[test]
fn refuses_writes_and_attached_files() {
    let (_directory, path) = database();
    for sql in [
        "DELETE FROM items",
        "ATTACH DATABASE '/tmp/other.sqlite' AS other",
        "PRAGMA journal_mode = DELETE",
    ] {
        assert!(query(&path, sql).is_err(), "{sql}");
    }
}

#[test]
fn copies_the_committed_database() {
    let (directory, path) = database();
    let output = directory.path().join("export.sqlite");
    copy(&path, &output).unwrap();
    let count: i64 = Connection::open(&output)
        .unwrap()
        .query_row("SELECT count(*) FROM items", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 2);
}
