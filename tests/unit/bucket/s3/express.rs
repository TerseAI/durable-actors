use std::{collections::BTreeMap, sync::Mutex};

use axum::{
    Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::put,
};

use super::*;

fn actor() -> crate::actor::ActorKey {
    crate::actor::ActorKey {
        project_id: "tenant".into(),
        actor_name: "Counter".into(),
        actor_id: "one".into(),
    }
}

fn config() -> SnapshotStoreConfig {
    serde_json::from_value(
        serde_json::json!({"type": "rapid", "archive_bucket": "archive",
        "buckets": [{"bucket": "logs--usw2-az1--x-s3", "zone": "usw2-az1"}]}),
    )
    .unwrap()
}

#[test]
fn hosts_reach_only_their_own_segments() -> Result<()> {
    let segment = format!("{}abc.segment", log_prefix(&actor())?);
    let request = |bucket: &str, segment: &str| ExpressLogRequest::Delete {
        bucket: bucket.into(),
        segment: segment.into(),
    };
    authorize(
        &request("logs--usw2-az1--x-s3", &segment),
        &actor(),
        &config(),
    )?;
    assert!(
        authorize(
            &request("other--usw2-az1--x-s3", &segment),
            &actor(),
            &config()
        )
        .is_err()
    );
    let mut other = actor();
    other.actor_id = "two".into();
    assert!(
        authorize(
            &request("logs--usw2-az1--x-s3", &segment),
            &other,
            &config()
        )
        .is_err()
    );
    assert!(
        authorize(
            &request("logs--usw2-az1--x-s3", &format!("{segment}/x")),
            &actor(),
            &config()
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn express_buckets_name_their_zone() {
    let zone = |bucket: &str, zone: &str| RapidBucket {
        bucket: bucket.into(),
        zone: zone.into(),
    };
    assert!(validate_zone(&zone("logs--usw2-az1--x-s3", "usw2-az1")).is_ok());
    assert!(validate_zone(&zone("logs--usw2-az1--x-s3", "usw2-az2")).is_err());
    assert!(validate_zone(&zone("standard-bucket", "usw2-az1")).is_err());
}

#[tokio::test]
async fn appended_chunks_read_back_whole_and_in_ranges() -> Result<()> {
    let logs = FakeExpress::start().await?;
    let zone = ExpressZone {
        bucket: "logs--usw2-az1--x-s3".into(),
        logs: logs.clone(),
        http: reqwest::Client::new(),
    };
    let (replica, mut writer) = zone.open("segment").await?;
    assert_eq!(replica.generation, 0);
    writer
        .append_and_flush(Bytes::from_static(b"ab"), Payload::from(b"cd".as_slice()))
        .await?;
    let size = writer
        .append_and_flush(Bytes::from_static(b"ef"), Payload::default())
        .await?;
    assert_eq!(size, 6);

    assert_eq!(zone.read(&replica, false).await?.to_bytes()?, "abcdef");
    assert_eq!(zone.read_range(&replica, 3, 2).await?.to_bytes()?, "de");
    Ok(())
}

/// Signs URLs to an in-process server that keeps chunks in memory.
struct FakeExpress {
    origin: String,
    chunks: Arc<Mutex<BTreeMap<u64, Bytes>>>,
    _server: AbortOnDropHandle<std::io::Result<()>>,
}

impl FakeExpress {
    async fn start() -> Result<Arc<Self>> {
        let chunks = Arc::new(Mutex::new(BTreeMap::new()));
        let routes = Router::new()
            .route("/{seq}", put(store).get(load))
            .with_state(chunks.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let origin = format!("http://{}", listener.local_addr()?);
        let server =
            AbortOnDropHandle::new(tokio::spawn(
                async move { axum::serve(listener, routes).await },
            ));
        Ok(Arc::new(Self {
            origin,
            chunks,
            _server: server,
        }))
    }

    fn signed(&self, seq: u64) -> Signed {
        Signed {
            url: format!("{}/{seq}", self.origin),
            headers: Vec::new(),
        }
    }
}

#[async_trait]
impl ExpressLogs for FakeExpress {
    async fn handle(&self, request: ExpressLogRequest) -> Result<ExpressLogReply> {
        Ok(match request {
            ExpressLogRequest::Issue { first, count, .. } => ExpressLogReply::Issued {
                uploads: (first..first + count).map(|seq| self.signed(seq)).collect(),
            },
            ExpressLogRequest::Chunks { .. } => ExpressLogReply::Chunks {
                chunks: self
                    .chunks
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|(seq, bytes)| Chunk {
                        size: bytes.len() as u64,
                        download: self.signed(*seq),
                    })
                    .collect(),
            },
            ExpressLogRequest::Delete { .. } => ExpressLogReply::Deleted,
        })
    }
}

async fn store(
    State(chunks): State<Arc<Mutex<BTreeMap<u64, Bytes>>>>,
    Path(seq): Path<u64>,
    body: Bytes,
) -> StatusCode {
    match chunks.lock().unwrap().entry(seq) {
        std::collections::btree_map::Entry::Occupied(_) => StatusCode::PRECONDITION_FAILED,
        std::collections::btree_map::Entry::Vacant(entry) => {
            entry.insert(body);
            StatusCode::OK
        }
    }
}

async fn load(
    State(chunks): State<Arc<Mutex<BTreeMap<u64, Bytes>>>>,
    Path(seq): Path<u64>,
    headers: HeaderMap,
) -> Response {
    let bytes = chunks.lock().unwrap()[&seq].clone();
    let Some(range) = headers.get("range") else {
        return bytes.into_response();
    };
    let (first, last) = range.to_str().unwrap()["bytes=".len()..]
        .split_once('-')
        .unwrap();
    let (first, last): (usize, usize) = (first.parse().unwrap(), last.parse().unwrap());
    (StatusCode::PARTIAL_CONTENT, bytes.slice(first..=last)).into_response()
}
