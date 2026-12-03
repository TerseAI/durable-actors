pub(crate) mod access;
pub(crate) mod express;
pub(crate) mod host;

pub(crate) use access::{AwsAccess, SdkAssumeRole, TemporaryCredentials};
pub(crate) use express::{ExpressLogReply, ExpressLogRequest, ExpressLogs, S3ExpressLogs};

use std::{future::Future, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use aws_sdk_s3::{
    config::{retry::RetryConfig, timeout::TimeoutConfig},
    error::{ProvideErrorMetadata, SdkError},
    primitives::ByteStream,
    types::{ChecksumAlgorithm, ChecksumMode, CompletedMultipartUpload, CompletedPart},
};
use futures_util::{StreamExt, TryStreamExt};

use super::{Bucket, BucketObject};
use crate::payload::Payload;

/// Stops AWS clients in actor code from reading the node's instance credentials.
pub(crate) const EXECUTOR_ENVIRONMENT: &[(&str, &str)] = &[("AWS_EC2_METADATA_DISABLED", "true")];

/// Variables through which AWS clients in actor code could find the host's credentials.
pub(crate) fn is_credential_variable(name: &str) -> bool {
    name.starts_with("AWS_") && name != "AWS_EC2_METADATA_DISABLED"
        || matches!(name, "BOTO_CONFIG" | "BOTO_PATH")
}

const PART_BYTES: usize = 8 * 1024 * 1024;
const MAX_PARTS: usize = 10_000;
const PART_UPLOADS: usize = 8;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const PART_TIMEOUT: Duration = Duration::from_secs(60);
const TRANSFER_TIMEOUT: Duration = Duration::from_secs(300);
const LIST_TIMEOUT: Duration = Duration::from_secs(30);

/// Writes only create objects: S3 deployments keep ownership in Postgres, so no write replaces one.
pub struct S3Bucket {
    bucket: String,
    client: aws_sdk_s3::Client,
}

impl S3Bucket {
    pub fn new(bucket: &str, client: &aws_sdk_s3::Client) -> Result<Self> {
        ensure!(
            !bucket.is_empty() && !bucket.contains('/'),
            "invalid storage bucket"
        );
        Ok(Self {
            bucket: bucket.into(),
            client: configured_client(client),
        })
    }
}

#[async_trait]
impl Bucket for S3Bucket {
    async fn get(&self, key: &str) -> Result<Option<BucketObject>> {
        bounded(TRANSFER_TIMEOUT, self.read(key, None)).await
    }

    async fn range(&self, key: &str, start: u64, length: u64) -> Result<Option<BucketObject>> {
        ensure!(length > 0, "range length must be positive");
        let end = start + length - 1;
        let object = bounded(REQUEST_TIMEOUT, self.read(key, Some((start, end)))).await?;
        ensure!(
            object
                .as_ref()
                .is_none_or(|object| object.bytes.len() as u64 == length),
            "incomplete object range"
        );
        Ok(object)
    }

    async fn compare_and_swap(
        &self,
        key: &str,
        generation: Option<i64>,
        bytes: Payload,
    ) -> Result<bool> {
        if generation.is_some() {
            bail!("S3 storage only creates objects");
        }
        if bytes.len() > PART_BYTES {
            return bounded(TRANSFER_TIMEOUT, self.create_multipart(key, bytes)).await;
        }
        self.create(key, bytes).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        bounded(LIST_TIMEOUT, self.list_pages(prefix)).await
    }

    async fn download_to(&self, key: &str, path: &std::path::Path) -> Result<Option<u64>> {
        bounded(TRANSFER_TIMEOUT, self.download_file(key, path)).await
    }
}

#[async_trait]
impl crate::bundle::ArtifactSource for S3Bucket {
    async fn read(
        &self,
        file: &crate::bundle::BundleFile,
    ) -> Result<futures_util::stream::BoxStream<'static, Result<bytes::Bytes>>> {
        let body = self
            .open(&file.object, None)
            .await?
            .context("code artifact missing")?;
        Ok(Box::pin(futures_util::stream::try_unfold(
            body,
            |mut body| async move { anyhow::Ok(body.try_next().await?.map(|chunk| (chunk, body))) },
        )))
    }
}

impl S3Bucket {
    async fn create(&self, key: &str, bytes: Payload) -> Result<bool> {
        let body = in_memory(bytes).await?;
        let result = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .body(ByteStream::from(body))
            .checksum_algorithm(ChecksumAlgorithm::Crc32C)
            .if_none_match("*")
            .customize()
            .config_override(single_attempt())
            .send()
            .await;
        match result {
            Ok(_) => Ok(true),
            Err(error) if is_precondition_miss(&error) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    async fn create_multipart(&self, key: &str, bytes: Payload) -> Result<bool> {
        let upload_id = self
            .client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(key)
            .checksum_algorithm(ChecksumAlgorithm::Crc32C)
            .send()
            .await?
            .upload_id()
            .context("S3 multipart upload missing upload ID")?
            .to_owned();
        let result = match self.upload_parts(key, &upload_id, bytes).await {
            Ok(parts) => self.complete(key, &upload_id, parts).await,
            Err(error) => Err(error),
        };
        if !matches!(result, Ok(true)) {
            self.abort(key, &upload_id).await;
        }
        result
    }

    async fn upload_parts(
        &self,
        key: &str,
        upload_id: &str,
        bytes: Payload,
    ) -> Result<Vec<CompletedPart>> {
        let size = bytes.len().div_ceil(MAX_PARTS).max(PART_BYTES);
        let parts = (0..bytes.len())
            .step_by(size)
            .enumerate()
            .map(|(index, offset)| {
                let part = bytes.slice(offset..bytes.len().min(offset + size));
                self.upload_part(key, upload_id, i32::try_from(index + 1), part)
            });
        futures_util::stream::iter(parts)
            .buffered(PART_UPLOADS)
            .try_collect()
            .await
    }

    async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        number: Result<i32, std::num::TryFromIntError>,
        part: Payload,
    ) -> Result<CompletedPart> {
        let number = number?;
        let body = in_memory(part).await?;
        let response = self
            .client
            .upload_part()
            .bucket(&self.bucket)
            .key(key)
            .upload_id(upload_id)
            .part_number(number)
            .body(ByteStream::from(body))
            .checksum_algorithm(ChecksumAlgorithm::Crc32C)
            .customize()
            .config_override(
                aws_sdk_s3::config::Builder::new().timeout_config(transfer_timeouts(PART_TIMEOUT)),
            )
            .send()
            .await?;
        Ok(CompletedPart::builder()
            .part_number(number)
            .e_tag(response.e_tag().context("S3 part missing ETag")?)
            .checksum_crc32_c(
                response
                    .checksum_crc32_c()
                    .context("S3 part missing CRC32C checksum")?,
            )
            .build())
    }

    async fn complete(
        &self,
        key: &str,
        upload_id: &str,
        parts: Vec<CompletedPart>,
    ) -> Result<bool> {
        let result = self
            .client
            .complete_multipart_upload()
            .bucket(&self.bucket)
            .key(key)
            .upload_id(upload_id)
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .set_parts(Some(parts))
                    .build(),
            )
            .if_none_match("*")
            .customize()
            .config_override(single_attempt().timeout_config(transfer_timeouts(TRANSFER_TIMEOUT)))
            .send()
            .await;
        match result {
            Ok(_) => Ok(true),
            Err(error) if is_precondition_miss(&error) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    async fn abort(&self, key: &str, upload_id: &str) {
        let _ = self
            .client
            .abort_multipart_upload()
            .bucket(&self.bucket)
            .key(key)
            .upload_id(upload_id)
            .send()
            .await;
    }

    async fn list_pages(&self, prefix: &str) -> Result<Vec<String>> {
        let mut keys = Vec::new();
        let mut pages = self
            .client
            .list_objects_v2()
            .bucket(&self.bucket)
            .prefix(prefix)
            .into_paginator()
            .send();
        while let Some(page) = pages.next().await {
            for object in page?.contents() {
                keys.push(
                    object
                        .key()
                        .context("listed S3 object missing key")?
                        .to_owned(),
                );
            }
        }
        Ok(keys)
    }

    async fn read(&self, key: &str, range: Option<(u64, u64)>) -> Result<Option<BucketObject>> {
        let Some(mut body) = self.open(key, range).await? else {
            return Ok(None);
        };
        let mut download = crate::payload::Download::new();
        while let Some(chunk) = body.next().await {
            download = download.append(chunk?).await?;
        }
        let bytes = download.finish().await?;
        Ok(Some(BucketObject {
            generation: 0,
            bytes,
        }))
    }

    async fn download_file(&self, key: &str, path: &std::path::Path) -> Result<Option<u64>> {
        use tokio::io::AsyncWriteExt;
        let Some(mut body) = self.open(key, None).await? else {
            return Ok(None);
        };
        let mut file = tokio::fs::File::create_new(path).await?;
        let mut length = 0;
        while let Some(chunk) = body.next().await {
            let chunk = chunk?;
            file.write_all(&chunk).await?;
            length += chunk.len() as u64;
        }
        file.flush().await?;
        Ok(Some(length))
    }

    /// The object's body, checked against its length and, when whole, its checksum.
    async fn open(&self, key: &str, range: Option<(u64, u64)>) -> Result<Option<ByteStream>> {
        let response = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .set_range(range.map(|(start, end)| format!("bytes={start}-{end}")))
            .checksum_mode(ChecksumMode::Enabled)
            .send()
            .await;
        let response = match response {
            Ok(response) => response,
            Err(error) if status(&error) == Some(404) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        match range {
            Some((start, end)) => validate_content_range(response.content_range(), start, end)?,
            None => ensure!(
                response.content_range().is_none(),
                "S3 returned a partial object for a full download"
            ),
        }
        Ok(Some(response.body))
    }
}

async fn in_memory(bytes: Payload) -> Result<bytes::Bytes> {
    Ok(match bytes {
        Payload::Memory(bytes) => bytes,
        file => tokio::task::spawn_blocking(move || file.to_bytes()).await??,
    })
}

fn configured_client(client: &aws_sdk_s3::Client) -> aws_sdk_s3::Client {
    let timeout = TimeoutConfig::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .read_timeout(Duration::from_secs(5))
        .operation_attempt_timeout(Duration::from_secs(5))
        .operation_timeout(REQUEST_TIMEOUT)
        .build();
    let retry = RetryConfig::standard()
        .with_max_attempts(3)
        .with_initial_backoff(Duration::from_millis(100))
        .with_max_backoff(Duration::from_secs(1));
    aws_sdk_s3::Client::from_conf(
        client
            .config()
            .to_builder()
            .timeout_config(timeout)
            .retry_config(retry)
            .build(),
    )
}

async fn bounded<T>(timeout: Duration, operation: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout(timeout, operation)
        .await
        .context("S3 operation timed out")?
}

/// A create that times out may have succeeded; `super::replace` reconciles it by content.
fn single_attempt() -> aws_sdk_s3::config::Builder {
    aws_sdk_s3::config::Builder::new().retry_config(RetryConfig::disabled())
}

/// An override replaces the client's timeouts wholesale, so every limit is restated.
fn transfer_timeouts(attempt: Duration) -> TimeoutConfig {
    TimeoutConfig::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .read_timeout(attempt)
        .operation_attempt_timeout(attempt)
        .operation_timeout(TRANSFER_TIMEOUT)
        .build()
}

fn validate_content_range(value: Option<&str>, start: u64, end: u64) -> Result<()> {
    let total = value
        .and_then(|value| value.strip_prefix(&format!("bytes {start}-{end}/")))
        .context("S3 range response does not match the requested range")?;
    ensure!(
        total.parse::<u64>().is_ok_and(|total| total > end),
        "S3 range response has an invalid object length"
    );
    Ok(())
}

fn status<E>(error: &SdkError<E>) -> Option<u16> {
    error
        .raw_response()
        .map(|response| response.status().as_u16())
}

/// 412 when the object exists; 409 when a concurrent create of the same key won.
pub(super) fn is_precondition_miss<E: ProvideErrorMetadata>(error: &SdkError<E>) -> bool {
    match status(error) {
        Some(412) => true,
        Some(409) => error.code() == Some("ConditionalRequestConflict"),
        _ => false,
    }
}

#[cfg(test)]
#[path = "../../tests/unit/bucket/s3.rs"]
mod tests;
