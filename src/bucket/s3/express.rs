//! Rapid logs in S3 Express One Zone directory buckets. Express cannot narrow credentials to an
//! actor's prefix, so only the control plane holds them: it signs each chunk a host uploads and
//! lists, fences and deletes segments for it. A segment is a run of chunk objects, one per flush.

use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use aws_sdk_s3::presigning::{PresignedRequest, PresigningConfig};
use bytes::Bytes;
use futures_util::{StreamExt as _, TryStreamExt as _};
use serde::{Deserialize, Serialize};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

use crate::{
    bucket::{
        Bucket, ManifestStore, RapidBucket, RapidPlacement, RapidSnapshots, SnapshotStoreConfig,
        rapid::{LogWriter, LogZone, Replica, bounded, bounded_transfer, log_prefix},
    },
    payload::{Download, Payload},
};

const UPLOADS_PER_REQUEST: u64 = 128;
/// Most segments see few writes, so a writer starts with a small batch and doubles it.
const FIRST_UPLOADS: u64 = 8;
const PREFETCH_BELOW: usize = 32;
const URL_LIFETIME: Duration = Duration::from_secs(300);
/// A writer holds at most its current batch and one prefetched batch.
const OUTSTANDING_UPLOADS: u64 = 2 * UPLOADS_PER_REQUEST;
const REQUESTS_IN_FLIGHT: usize = 16;

pub(crate) fn snapshots(
    config: &SnapshotStoreConfig,
    archive: Arc<dyn Bucket>,
    manifests: Arc<dyn ManifestStore>,
    logs: Arc<dyn ExpressLogs>,
    stop: CancellationToken,
    actor: Option<&crate::actor::ActorKey>,
) -> Result<RapidSnapshots> {
    validate_zones(config)?;
    let http = reqwest::Client::new();
    RapidSnapshots::with_zones(
        config,
        archive,
        manifests,
        |placement| {
            Arc::new(ExpressZone {
                bucket: placement.bucket.clone(),
                logs: logs.clone(),
                http: http.clone(),
            })
        },
        stop,
        actor,
    )
}

/// The control plane opens Express segments for its hosts, so it cannot tell which is nearest.
pub(crate) fn validate_zones(config: &SnapshotStoreConfig) -> Result<()> {
    let SnapshotStoreConfig::Rapid {
        buckets, placement, ..
    } = config
    else {
        return Ok(());
    };
    ensure!(
        *placement == RapidPlacement::All,
        "Rapid persistence on S3 requires placement all"
    );
    buckets.iter().try_for_each(validate_zone)
}

/// Directory bucket names end with their zone ID, as in `logs--usw2-az1--x-s3`.
fn validate_zone(placement: &RapidBucket) -> Result<()> {
    let name = placement
        .bucket
        .strip_suffix("--x-s3")
        .context("Rapid persistence on S3 requires S3 Express directory buckets")?;
    ensure!(
        placement.zone.contains("-az") && name.ends_with(&format!("--{}", placement.zone)),
        "Express bucket does not occupy its configured zone"
    );
    Ok(())
}

/// Admits a host's request only for its own actor's segments in a configured Express bucket.
pub(crate) fn authorize(
    request: &ExpressLogRequest,
    actor: &crate::actor::ActorKey,
    config: &SnapshotStoreConfig,
) -> Result<()> {
    let (buckets, _) = config
        .rapid_settings()
        .context("Express logs are not configured")?;
    let (bucket, segment) = request.target();
    ensure!(
        buckets.iter().any(|placement| placement.bucket == bucket),
        "unknown Express log bucket"
    );
    let name = segment
        .strip_prefix(&log_prefix(actor)?)
        .context("Express log segment belongs to another actor")?;
    ensure!(!name.contains('/'), "invalid Express log segment");
    Ok(())
}

#[async_trait]
pub(crate) trait ExpressLogs: Send + Sync {
    async fn handle(&self, request: ExpressLogRequest) -> Result<ExpressLogReply>;
}

#[async_trait]
impl ExpressLogs for crate::control_plane::ControlPlaneClient {
    async fn handle(&self, request: ExpressLogRequest) -> Result<ExpressLogReply> {
        self.express_log(request).await
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub(crate) enum ExpressLogRequest {
    Issue {
        bucket: String,
        segment: String,
        first: u64,
        count: u64,
    },
    Chunks {
        bucket: String,
        segment: String,
        fence: bool,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "reply", rename_all = "snake_case")]
pub(crate) enum ExpressLogReply {
    Issued { uploads: Vec<Signed> },
    Chunks { chunks: Vec<Chunk> },
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Signed {
    url: String,
    headers: Vec<(String, String)>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Chunk {
    size: u64,
    download: Signed,
}

impl ExpressLogRequest {
    fn target(&self) -> (&str, &str) {
        match self {
            Self::Issue {
                bucket, segment, ..
            }
            | Self::Chunks {
                bucket, segment, ..
            } => (bucket, segment),
        }
    }
}

impl std::fmt::Debug for Signed {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Signed { .. }")
    }
}

impl Signed {
    fn request(&self, http: &reqwest::Client, method: reqwest::Method) -> reqwest::RequestBuilder {
        self.headers
            .iter()
            .fold(http.request(method, &self.url), |request, (name, value)| {
                request.header(name, value)
            })
    }
}

#[derive(Clone)]
struct ExpressZone {
    bucket: String,
    logs: Arc<dyn ExpressLogs>,
    http: reqwest::Client,
}

#[async_trait]
impl LogZone for ExpressZone {
    fn bucket(&self) -> &str {
        &self.bucket
    }

    fn generation_valid(&self, generation: i64) -> bool {
        generation == 0
    }

    async fn open(&self, object: &str) -> Result<(Replica, Box<dyn LogWriter>)> {
        let writer = ExpressWriter {
            uploads: issue(self.clone(), object.into(), 1, FIRST_UPLOADS)
                .await?
                .into(),
            batch: FIRST_UPLOADS,
            zone: self.clone(),
            segment: object.into(),
            pending: None,
            next: 1,
            size: 0,
        };
        let replica = Replica {
            bucket: self.bucket.clone(),
            object: object.into(),
            generation: 0,
        };
        Ok((replica, Box::new(writer)))
    }

    async fn read(&self, replica: &Replica, fence: bool) -> Result<Payload> {
        self.read_parts(&replica.object, fence, |chunks| {
            Ok(chunks
                .into_iter()
                .map(|chunk| (chunk.download, None, chunk.size))
                .collect())
        })
        .await
    }

    async fn read_range(&self, replica: &Replica, start: u64, length: u64) -> Result<Payload> {
        self.read_parts(&replica.object, false, |chunks| {
            range_parts(chunks, start, length)
        })
        .await
    }

    /// Opening a segment writes nothing, so an unused one has no objects; its URLs expire.
    async fn delete(&self, _: &Replica) -> Result<()> {
        Ok(())
    }
}

impl ExpressZone {
    /// A URL dies with the control plane's Express session, so a read whose fetch fails lists and
    /// signs again once. Listing again with a fence finds the same end.
    async fn read_parts(
        &self,
        segment: &str,
        fence: bool,
        parts: impl Fn(Vec<Chunk>) -> Result<Vec<Part>> + Send + Sync,
    ) -> Result<Payload> {
        let mut retried = false;
        loop {
            let chunks = bounded(self.chunks(segment, fence)).await?;
            match self.download(parts(chunks)?).await {
                Err(error) if !retried && fetch_failed(&error) => retried = true,
                result => return result,
            }
        }
    }

    async fn chunks(&self, segment: &str, fence: bool) -> Result<Vec<Chunk>> {
        let request = ExpressLogRequest::Chunks {
            bucket: self.bucket.clone(),
            segment: segment.into(),
            fence,
        };
        match self.logs.handle(request).await? {
            ExpressLogReply::Chunks { chunks } => Ok(chunks),
            _ => bail!("unexpected Express log reply"),
        }
    }

    /// Fetches a few chunks at a time, each within its own deadline, and joins them in order.
    async fn download(&self, parts: Vec<Part>) -> Result<Payload> {
        let mut fetches = futures_util::stream::iter(parts)
            .map(|(signed, range, bytes)| bounded_transfer(bytes, self.fetch(signed, range)))
            .buffered(REQUESTS_IN_FLIGHT);
        let mut download = Download::new();
        while let Some(bytes) = fetches.try_next().await? {
            download = download.append(bytes).await?;
        }
        download.finish().await
    }

    async fn fetch(&self, signed: Signed, range: Option<(u64, u64)>) -> Result<Bytes> {
        let mut request = signed.request(&self.http, reqwest::Method::GET);
        if let Some((first, last)) = range {
            request = request.header("range", format!("bytes={first}-{last}"));
        }
        Ok(request.send().await?.error_for_status()?.bytes().await?)
    }
}

/// A chunk's URL, the byte range to fetch from it (whole when absent) and the bytes expected.
type Part = (Signed, Option<(u64, u64)>, u64);

fn range_parts(chunks: Vec<Chunk>, start: u64, length: u64) -> Result<Vec<Part>> {
    let end = start + length;
    let mut parts = Vec::new();
    let mut offset = 0;
    for chunk in chunks {
        let (first, last) = (start.max(offset), end.min(offset + chunk.size));
        if first < last {
            let range = (first - offset, last - offset - 1);
            parts.push((chunk.download, Some(range), last - first));
        }
        offset += chunk.size;
    }
    ensure!(offset >= end, "incomplete Express range");
    Ok(parts)
}

fn fetch_failed(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| cause.is::<reqwest::Error>())
}

/// Writes one chunk object per flush through create-only URLs issued ahead of time, fetching
/// the next batch in the background once the current one runs low.
struct ExpressWriter {
    zone: ExpressZone,
    segment: String,
    uploads: VecDeque<Signed>,
    pending: Option<AbortOnDropHandle<Result<Vec<Signed>>>>,
    batch: u64,
    next: u64,
    size: u64,
}

#[async_trait]
impl LogWriter for ExpressWriter {
    async fn append_and_flush(&mut self, header: Bytes, state: Payload) -> Result<u64> {
        let length = (header.len() + state.len()) as u64;
        ensure!(length > 0, "empty Express log append");
        for _ in 0..2 {
            let upload = self.take().await?;
            let body = futures_util::StreamExt::chain(
                futures_util::stream::once(std::future::ready(Ok(header.clone()))),
                state.chunks(),
            );
            let sent = upload
                .request(&self.zone.http, reqwest::Method::PUT)
                .header(reqwest::header::CONTENT_LENGTH, length)
                .body(reqwest::Body::wrap_stream(body))
                .send()
                .await;
            let status = match sent {
                Ok(response) => response.status(),
                Err(error) => {
                    self.reset();
                    return Err(error.into());
                }
            };
            match status {
                status if status.is_success() => {
                    self.next += 1;
                    self.size += length;
                    self.prefetch();
                    return Ok(self.size);
                }
                reqwest::StatusCode::PRECONDITION_FAILED => bail!("Express log segment was fenced"),
                // A URL dies with the control plane's Express session; nothing was written.
                reqwest::StatusCode::FORBIDDEN | reqwest::StatusCode::BAD_REQUEST => self.reset(),
                status => {
                    self.reset();
                    bail!("Express log append failed with {status}")
                }
            }
        }
        bail!("Express upload URLs expired before use")
    }
}

impl ExpressWriter {
    /// The first queued upload signs chunk `next`; a pending batch starts after the last one.
    async fn take(&mut self) -> Result<Signed> {
        if self.uploads.is_empty() {
            let batch = match self.pending.take() {
                Some(pending) => pending.await??,
                None => {
                    issue(
                        self.zone.clone(),
                        self.segment.clone(),
                        self.next,
                        self.batch,
                    )
                    .await?
                }
            };
            self.uploads = batch.into();
        }
        self.uploads.pop_front().context("no Express upload URL")
    }

    fn prefetch(&mut self) {
        if self.pending.is_none() && self.uploads.len() <= PREFETCH_BELOW {
            let first = self.next + self.uploads.len() as u64;
            self.batch = (self.batch * 2).min(UPLOADS_PER_REQUEST);
            let batch = issue(self.zone.clone(), self.segment.clone(), first, self.batch);
            self.pending = Some(AbortOnDropHandle::new(tokio::spawn(batch)));
        }
    }

    fn reset(&mut self) {
        self.uploads.clear();
        self.pending = None;
    }
}

async fn issue(zone: ExpressZone, segment: String, first: u64, count: u64) -> Result<Vec<Signed>> {
    let request = ExpressLogRequest::Issue {
        bucket: zone.bucket,
        segment,
        first,
        count,
    };
    match zone.logs.handle(request).await? {
        ExpressLogReply::Issued { uploads } => Ok(uploads),
        _ => bail!("unexpected Express log reply"),
    }
}

/// The control plane's side: signs chunk uploads and fences abandoned segments. A writer appends one
/// chunk at a time and readers stop at the first missing or empty chunk, so a fence ends the log
/// with one empty chunk at its first gap.
pub(crate) struct S3ExpressLogs(pub aws_sdk_s3::Client);

#[async_trait]
impl ExpressLogs for S3ExpressLogs {
    async fn handle(&self, request: ExpressLogRequest) -> Result<ExpressLogReply> {
        Ok(match request {
            ExpressLogRequest::Issue {
                bucket,
                segment,
                first,
                count,
            } => ExpressLogReply::Issued {
                uploads: self.issue(&bucket, &segment, first, count).await?,
            },
            ExpressLogRequest::Chunks {
                bucket,
                segment,
                fence,
            } => ExpressLogReply::Chunks {
                chunks: self.chunks(&bucket, &segment, fence).await?,
            },
        })
    }
}

impl S3ExpressLogs {
    async fn issue(
        &self,
        bucket: &str,
        segment: &str,
        first: u64,
        count: u64,
    ) -> Result<Vec<Signed>> {
        let end = first
            .checked_add(count)
            .context("invalid Express upload request")?;
        ensure!(
            first > 0 && (1..=UPLOADS_PER_REQUEST).contains(&count),
            "invalid Express upload request"
        );
        ensure!(
            !self.exists(bucket, &sealed(segment)).await?,
            "Express log segment is sealed"
        );
        let mut uploads = Vec::new();
        for seq in first..end {
            let request = self
                .0
                .put_object()
                .bucket(bucket)
                .key(chunk(segment, seq))
                .if_none_match("*")
                .presigned(PresigningConfig::expires_in(URL_LIFETIME)?)
                .await?;
            uploads.push(signed(&request));
        }
        Ok(uploads)
    }

    async fn chunks(&self, bucket: &str, segment: &str, fence: bool) -> Result<Vec<Chunk>> {
        if fence {
            self.create(bucket, &sealed(segment)).await?;
        }
        let mut sizes = BTreeMap::new();
        for (key, size) in self.listing(bucket, segment).await? {
            let name = key.strip_prefix(&format!("{segment}/")).unwrap_or_default();
            if let Ok(seq) = name.parse::<u64>() {
                sizes.insert(seq, size);
            }
        }
        if fence {
            self.end(bucket, segment, &mut sizes).await?;
        }
        let mut chunks = Vec::new();
        for seq in 1.. {
            let Some(&size) = sizes.get(&seq).filter(|size| **size > 0) else {
                break;
            };
            let request = self
                .0
                .get_object()
                .bucket(bucket)
                .key(chunk(segment, seq))
                .presigned(PresigningConfig::expires_in(URL_LIFETIME)?)
                .await?;
            chunks.push(Chunk {
                size,
                download: signed(&request),
            });
        }
        Ok(chunks)
    }

    /// Deletes every object of a segment: its chunks and seal.
    pub(crate) async fn delete_segment(&self, bucket: &str, segment: &str) -> Result<()> {
        let keys = self.listing(bucket, segment).await?.into_keys();
        futures_util::stream::iter(keys)
            .map(|key| async move {
                self.0
                    .delete_object()
                    .bucket(bucket)
                    .key(key)
                    .send()
                    .await?;
                anyhow::Ok(())
            })
            .buffer_unordered(REQUESTS_IN_FLIGHT)
            .try_collect()
            .await
    }

    /// Writes the empty chunk at the log's first gap, counting uploads that land there first.
    /// Sealing stops new URLs, so only those a writer already holds can land.
    async fn end(&self, bucket: &str, segment: &str, sizes: &mut BTreeMap<u64, u64>) -> Result<()> {
        let gap = (1..)
            .find(|seq| sizes.get(seq).is_none_or(|size| *size == 0))
            .unwrap_or(1);
        if sizes.contains_key(&gap) {
            return Ok(());
        }
        for seq in gap..=gap + OUTSTANDING_UPLOADS {
            if self.create(bucket, &chunk(segment, seq)).await? {
                return Ok(());
            }
            let size = self.size(bucket, &chunk(segment, seq)).await?;
            sizes.insert(seq, size);
            if size == 0 {
                return Ok(());
            }
        }
        bail!("Express log segment kept growing after it was sealed")
    }

    async fn listing(&self, bucket: &str, segment: &str) -> Result<BTreeMap<String, u64>> {
        let mut objects = BTreeMap::new();
        let mut pages = self
            .0
            .list_objects_v2()
            .bucket(bucket)
            .prefix(format!("{segment}/"))
            .into_paginator()
            .send();
        while let Some(page) = pages.next().await {
            for object in page?.contents() {
                objects.insert(
                    object.key().context("listed object missing key")?.into(),
                    u64::try_from(object.size().unwrap_or_default())?,
                );
            }
        }
        Ok(objects)
    }

    async fn create(&self, bucket: &str, key: &str) -> Result<bool> {
        match self
            .0
            .put_object()
            .bucket(bucket)
            .key(key)
            .if_none_match("*")
            .send()
            .await
        {
            Ok(_) => Ok(true),
            Err(error) if super::is_precondition_miss(&error) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    async fn exists(&self, bucket: &str, key: &str) -> Result<bool> {
        match self.0.head_object().bucket(bucket).key(key).send().await {
            Ok(_) => Ok(true),
            Err(error) if error.as_service_error().is_some_and(|e| e.is_not_found()) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    async fn size(&self, bucket: &str, key: &str) -> Result<u64> {
        let object = self.0.head_object().bucket(bucket).key(key).send().await?;
        Ok(u64::try_from(object.content_length().unwrap_or_default())?)
    }
}

fn sealed(segment: &str) -> String {
    format!("{segment}/sealed")
}

fn chunk(segment: &str, seq: u64) -> String {
    format!("{segment}/{seq:010}")
}

fn signed(request: &PresignedRequest) -> Signed {
    Signed {
        url: request.uri().to_owned(),
        headers: request
            .headers()
            .map(|(name, value)| (name.to_owned(), value.to_owned()))
            .collect(),
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/bucket/s3/express.rs"]
mod tests;
