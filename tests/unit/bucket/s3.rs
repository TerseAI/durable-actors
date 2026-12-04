use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
};

use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
};

use super::*;

#[tokio::test]
async fn creates_objects_once_and_reads_them_back() -> Result<()> {
    let server = FakeS3::start().await?;
    let bucket = server.bucket()?;

    assert!(
        bucket
            .compare_and_swap("a/one", None, b"first".as_slice().into())
            .await?
    );
    assert!(
        !bucket
            .compare_and_swap("a/one", None, b"second".as_slice().into())
            .await?
    );
    assert!(
        bucket
            .compare_and_swap("a/one", Some(1), b"x".as_slice().into())
            .await
            .is_err()
    );

    let object = bucket.get("a/one").await?.unwrap();
    assert_eq!(object.bytes.to_bytes()?, "first");
    assert_eq!(object.generation, 0);
    assert_eq!(
        bucket
            .range("a/one", 1, 3)
            .await?
            .unwrap()
            .bytes
            .to_bytes()?,
        "irs"
    );
    assert!(bucket.get("a/missing").await?.is_none());
    assert_eq!(bucket.list("a/").await?, ["a/one"]);
    Ok(())
}

#[tokio::test]
async fn large_objects_upload_in_parts() -> Result<()> {
    let server = FakeS3::start().await?;
    let bucket = server.bucket()?;
    let bytes: Vec<u8> = (0..PART_BYTES * 2 + 3).map(|i| i as u8).collect();

    assert!(
        bucket
            .compare_and_swap("large", None, bytes.clone().into())
            .await?
    );
    assert!(
        !bucket
            .compare_and_swap("large", None, bytes.clone().into())
            .await?
    );

    assert_eq!(bucket.get("large").await?.unwrap().bytes.to_bytes()?, bytes);
    let path = tempfile::tempdir()?.keep().join("large");
    assert_eq!(
        bucket.download_to("large", &path).await?,
        Some(bytes.len() as u64)
    );
    assert_eq!(std::fs::read(path)?, bytes);
    Ok(())
}

#[derive(Clone, Default)]
struct Objects {
    stored: Arc<Mutex<BTreeMap<String, Bytes>>>,
    parts: Arc<Mutex<BTreeMap<(String, i32), Bytes>>>,
}

/// An S3 bucket named `bucket`, kept in memory.
pub(super) struct FakeS3 {
    endpoint: String,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl FakeS3 {
    pub(super) async fn start() -> Result<Self> {
        let routes = Router::new()
            .route("/bucket", get(list))
            .route("/bucket/", get(list))
            .route(
                "/bucket/{*key}",
                get(read).put(write).post(multipart).delete(remove),
            )
            .layer(DefaultBodyLimit::disable())
            .with_state(Objects::default());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let task = tokio::spawn(async move { axum::serve(listener, routes).await });
        Ok(Self { endpoint, task })
    }

    fn bucket(&self) -> Result<S3Bucket> {
        S3Bucket::new("bucket", &self.client())
    }

    pub(super) fn client(&self) -> aws_sdk_s3::Client {
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
            .credentials_provider(aws_sdk_s3::config::Credentials::for_tests())
            .region(aws_sdk_s3::config::Region::new("us-west-2"))
            .endpoint_url(&self.endpoint)
            .force_path_style(true)
            .build();
        aws_sdk_s3::Client::from_conf(config)
    }
}

impl Drop for FakeS3 {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn read(
    State(objects): State<Objects>,
    Path(key): Path<String>,
    headers: HeaderMap,
) -> Response {
    let Some(bytes) = objects.stored.lock().unwrap().get(&key).cloned() else {
        return error(StatusCode::NOT_FOUND, "NoSuchKey");
    };
    let Some(range) = headers.get("range") else {
        return bytes.into_response();
    };
    let (start, end) = range.to_str().unwrap()["bytes=".len()..]
        .split_once('-')
        .unwrap();
    let (start, end): (usize, usize) = (start.parse().unwrap(), end.parse().unwrap());
    (
        StatusCode::PARTIAL_CONTENT,
        [(
            "content-range",
            format!("bytes {start}-{end}/{}", bytes.len()),
        )],
        bytes.slice(start..=end),
    )
        .into_response()
}

async fn write(
    State(objects): State<Objects>,
    Path(key): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Some(number) = query.get("partNumber") {
        let checksum = headers["x-amz-checksum-crc32c"].clone();
        objects
            .parts
            .lock()
            .unwrap()
            .insert((key, number.parse().unwrap()), body);
        return ([
            ("etag", "\"part\"".parse().unwrap()),
            ("x-amz-checksum-crc32c", checksum),
        ])
        .into_response();
    }
    create(&objects, key, &headers, body)
}

async fn multipart(
    State(objects): State<Objects>,
    Path(key): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    if query.contains_key("uploads") {
        return xml(format!(
            "<InitiateMultipartUploadResult><Key>{key}</Key><UploadId>upload</UploadId></InitiateMultipartUploadResult>"
        ));
    }
    let parts = std::mem::take(&mut *objects.parts.lock().unwrap());
    let body: Vec<u8> = parts.into_values().flat_map(|part| part.to_vec()).collect();
    let response = create(&objects, key.clone(), &headers, body.into());
    if response.status() != StatusCode::OK {
        return response;
    }
    xml(format!(
        "<CompleteMultipartUploadResult><Key>{key}</Key><ETag>\"whole\"</ETag></CompleteMultipartUploadResult>"
    ))
}

/// Deletes an object, or aborts a multipart upload when the request names one.
async fn remove(
    State(objects): State<Objects>,
    Path(key): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> StatusCode {
    if !query.contains_key("uploadId") {
        objects.stored.lock().unwrap().remove(&key);
    }
    StatusCode::NO_CONTENT
}

async fn list(
    State(objects): State<Objects>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let prefix = query.get("prefix").cloned().unwrap_or_default();
    let contents: String = objects
        .stored
        .lock()
        .unwrap()
        .iter()
        .filter(|(key, _)| key.starts_with(&prefix))
        .map(|(key, bytes)| {
            format!(
                "<Contents><Key>{key}</Key><Size>{}</Size></Contents>",
                bytes.len()
            )
        })
        .collect();
    xml(format!(
        "<ListBucketResult><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>"
    ))
}

fn create(objects: &Objects, key: String, headers: &HeaderMap, body: Bytes) -> Response {
    assert_eq!(headers.get("if-none-match").unwrap(), "*");
    let mut stored = objects.stored.lock().unwrap();
    if stored.contains_key(&key) {
        return error(StatusCode::PRECONDITION_FAILED, "PreconditionFailed");
    }
    stored.insert(key, body);
    ([("etag", "\"object\"")]).into_response()
}

fn xml(body: String) -> Response {
    ([("content-type", "application/xml")], body).into_response()
}

fn error(status: StatusCode, code: &str) -> Response {
    (status, xml(format!("<Error><Code>{code}</Code></Error>"))).into_response()
}
