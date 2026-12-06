use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::Body,
    extract::{Json, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use futures_util::TryStreamExt;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use tokio_util::io::ReaderStream;

use super::{FILE_CHUNK_BYTES, server::NodeCache, slots::Departure};
use crate::actor::ActorKey;

const RECORD_HEADER: &str = "x-handoff-record";
/// When the sending node parked the database, in milliseconds since the Unix epoch.
const PARKED_AT_HEADER: &str = "x-handoff-parked-at";
/// Above the 10 GB database cap, with room for the WAL it may outgrow it by.
const MAX_DATABASE_BYTES: u64 = 12 * 1024 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
pub(crate) struct HandoffSend {
    pub actor: ActorKey,
    /// The node cache that takes the database, e.g. `http://10.0.0.7:7103`.
    pub target: String,
}

/// Routes a cordoned node's cache uses to hand its parked databases to caches on other nodes.
/// The pool manager drives them with a handoff ticket, which a host token can never stand in for.
pub(super) fn routes() -> Router<NodeCache> {
    Router::new()
        .route("/handoff/parked", get(parked))
        .route("/handoff/send", post(send))
        .route("/handoff/receive", put(receive))
}

async fn parked(State(cache): State<NodeCache>, headers: HeaderMap) -> Response {
    if let Err(status) = authorize(&cache, &headers) {
        return status.into_response();
    }
    match cache.slots.parked_newest_first().await {
        Ok(parked) => Json(parked).into_response(),
        Err(error) => {
            tracing::warn!(error = %format!("{error:#}"), "could not list parked databases");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

async fn send(
    State(cache): State<NodeCache>,
    headers: HeaderMap,
    Json(request): Json<HandoffSend>,
) -> StatusCode {
    let authorization = match authorize(&cache, &headers) {
        Ok(authorization) => authorization,
        Err(status) => return status,
    };
    let departure = match cache.slots.depart(&request.actor).await {
        Ok(Some(departure)) => departure,
        Ok(None) => return StatusCode::NOT_FOUND,
        Err(error) => {
            tracing::warn!(error = %format!("{error:#}"), "could not take a parked database out");
            return StatusCode::CONFLICT;
        }
    };
    let started = Instant::now();
    match deliver(&cache.http, &departure, &request.target, authorization).await {
        Ok(()) => {
            tracing::info!(
                event = "sqlite_handoff_sent",
                target = %request.target,
                bytes = departure.bytes,
                duration_ms = started.elapsed().as_secs_f64() * 1000.0
            );
            cache.slots.left(departure).await;
            StatusCode::NO_CONTENT
        }
        Err(error) => {
            tracing::warn!(error = %format!("{error:#}"), target = %request.target, "parked database handoff failed");
            cache.slots.stay(&request.actor, departure).await;
            StatusCode::BAD_GATEWAY
        }
    }
}

async fn receive(State(cache): State<NodeCache>, headers: HeaderMap, body: Body) -> StatusCode {
    if let Err(status) = authorize(&cache, &headers) {
        return status;
    }
    match arrive(&cache, &headers, body).await {
        Ok(()) => StatusCode::CREATED,
        Err(error) => {
            tracing::warn!(error = %format!("{error:#}"), "rejected a handed-off database");
            StatusCode::BAD_REQUEST
        }
    }
}

fn authorize<'a>(cache: &NodeCache, headers: &'a HeaderMap) -> Result<&'a str, StatusCode> {
    let authorization = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    cache
        .tokens
        .verify_handoff(authorization)
        .map_err(|_| StatusCode::UNAUTHORIZED)?;
    Ok(authorization)
}

async fn deliver(
    http: &reqwest::Client,
    departure: &Departure,
    target: &str,
    authorization: &str,
) -> Result<()> {
    let url = reqwest::Url::parse(target)?.join("/handoff/receive")?;
    ensure!(url.scheme() == "http", "handoff targets are node caches");
    let file = tokio::fs::File::open(departure.database()).await?;
    let body = reqwest::Body::wrap_stream(ReaderStream::with_capacity(file, FILE_CHUNK_BYTES));
    http.put(url)
        .header(header::AUTHORIZATION, authorization)
        .header(header::CONTENT_LENGTH, departure.bytes)
        .header(RECORD_HEADER, URL_SAFE_NO_PAD.encode(departure.record()?))
        .header(
            PARKED_AT_HEADER,
            departure
                .parked_at
                .duration_since(SystemTime::UNIX_EPOCH)?
                .as_millis()
                .to_string(),
        )
        .body(body)
        .send()
        .await?
        .error_for_status()?;
    Ok(())
}

async fn arrive(cache: &NodeCache, headers: &HeaderMap, body: Body) -> Result<()> {
    let record = URL_SAFE_NO_PAD.decode(
        headers
            .get(RECORD_HEADER)
            .context("handoff record missing")?
            .as_bytes(),
    )?;
    let expected: u64 = headers
        .get(header::CONTENT_LENGTH)
        .context("handoff length missing")?
        .to_str()?
        .parse()?;
    ensure!(
        expected <= MAX_DATABASE_BYTES,
        "handed-off database is too large"
    );
    let staged = cache.store.stage()?;
    let mut file = tokio::fs::File::from_std(staged.reopen()?);
    let mut received = 0u64;
    let mut chunks = body.into_data_stream();
    while let Some(chunk) = chunks.try_next().await? {
        received += chunk.len() as u64;
        ensure!(
            received <= expected,
            "handed-off database is longer than announced"
        );
        file.write_all(&chunk).await?;
    }
    ensure!(received == expected, "handed-off database is truncated");
    file.sync_all().await?;
    drop(file);
    let parked = cache
        .slots
        .arrive(&record, staged, parked_at(headers)?)
        .await?;
    tracing::info!(event = "sqlite_handoff_received", bytes = parked.bytes);
    Ok(())
}

/// A sender from before the header parked it just now, as far as it says.
fn parked_at(headers: &HeaderMap) -> Result<SystemTime> {
    let Some(millis) = headers.get(PARKED_AT_HEADER) else {
        return Ok(SystemTime::now());
    };
    let millis: u64 = millis.to_str()?.parse()?;
    Ok(SystemTime::UNIX_EPOCH + Duration::from_millis(millis))
}
