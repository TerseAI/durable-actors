use std::{collections::HashSet, sync::Arc, time::SystemTime};

use anyhow::{Context, Result};
use async_trait::async_trait;

use super::{S3Bucket, S3ExpressLogs};
use crate::{
    bucket::rapid::sweep::{History, Listed, SweepStore},
    payload::Payload,
    postgres::PostgresDatabase,
};

/// The history sweep's view of an S3 archive and its Express log buckets.
pub(crate) struct S3Sweep {
    client: aws_sdk_s3::Client,
    archive: String,
    replicas: HashSet<String>,
    history: History,
}

impl S3Sweep {
    pub(crate) async fn new(
        region: &str,
        archive: &str,
        placements: &[crate::bucket::RapidBucket],
        manifests: Option<PostgresDatabase>,
    ) -> Result<Self> {
        let sdk = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .region(aws_config::Region::new(region.to_owned()))
            .load()
            .await;
        Self::with_client(
            aws_sdk_s3::Client::new(&sdk),
            archive,
            placements,
            manifests,
        )
    }

    pub(crate) fn with_client(
        client: aws_sdk_s3::Client,
        archive: &str,
        placements: &[crate::bucket::RapidBucket],
        manifests: Option<PostgresDatabase>,
    ) -> Result<Self> {
        Ok(Self {
            history: History::new(Arc::new(S3Bucket::new(archive, &client)?), manifests),
            archive: archive.into(),
            replicas: placements.iter().map(|p| p.bucket.clone()).collect(),
            client,
        })
    }
}

#[async_trait]
impl SweepStore for S3Sweep {
    async fn page(&self, prefix: &str, page: &str) -> Result<(Vec<Listed>, String)> {
        let response = self
            .client
            .list_objects_v2()
            .bucket(&self.archive)
            .prefix(prefix)
            .set_continuation_token((!page.is_empty()).then(|| page.to_owned()))
            .send()
            .await?;
        let objects = response
            .contents()
            .iter()
            .map(|object| {
                Ok(Listed {
                    name: object.key().context("listed object missing key")?.into(),
                    created: object
                        .last_modified()
                        .and_then(|time| SystemTime::try_from(*time).ok())
                        .unwrap_or_else(SystemTime::now),
                    bytes: u64::try_from(object.size().unwrap_or_default())?,
                })
            })
            .collect::<Result<_>>()?;
        Ok((
            objects,
            response.next_continuation_token.unwrap_or_default(),
        ))
    }

    async fn kept(&self, actor: &str) -> Result<Vec<Listed>> {
        self.history.kept(actor).await
    }

    async fn get(&self, name: &str) -> Result<Option<Payload>> {
        self.history.get(name).await
    }

    async fn remember(&self, name: &str, bytes: Payload) -> Result<()> {
        self.history.remember(name, bytes).await
    }

    fn allows_replica(&self, bucket: &str) -> bool {
        self.replicas.contains(bucket)
    }

    /// Express replicas carry no generation; a segment's objects all go with it.
    async fn delete(&self, bucket: Option<&str>, name: &str, _: Option<i64>) -> Result<()> {
        match bucket {
            Some(bucket) => {
                S3ExpressLogs(self.client.clone())
                    .delete_segment(bucket, name)
                    .await
            }
            None => {
                self.client
                    .delete_object()
                    .bucket(&self.archive)
                    .key(name)
                    .send()
                    .await?;
                self.history.forget(name).await
            }
        }
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/bucket/s3/sweep.rs"]
mod tests;
