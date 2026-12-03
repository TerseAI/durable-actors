use std::sync::Arc;

use anyhow::{Result, ensure};
use tokio_util::sync::CancellationToken;

use super::process::{ControlPlaneStorageConfig, StoreKind};
use crate::bucket::{
    Bucket, BucketSnapshots, GcsBucket, ManifestStore, RapidSnapshots, S3Bucket, SnapshotStore,
    access::{BucketLocation, RuntimeAccess},
    s3,
};

/// Where actor state and code live.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum StorageProviderConfig {
    #[default]
    Gcs,
    /// Hosts get credentials by assuming `role_arn` with a session policy for their actor.
    S3 { region: String, role_arn: String },
}

impl StorageProviderConfig {
    pub(super) fn from_lookup(
        get: &mut impl FnMut(&str) -> Option<String>,
        ownership: StoreKind,
        persistence: &crate::bucket::SnapshotStoreConfig,
    ) -> Result<Self> {
        match get("DURABLE_ACTORS_STORAGE_PROVIDER").as_deref() {
            None | Some("gcs") => Ok(Self::Gcs),
            Some("s3") => {
                ensure!(
                    ownership == StoreKind::Postgres,
                    "S3 storage requires DURABLE_ACTORS_OWNERSHIP_STORE=postgres"
                );
                s3::express::validate_zones(persistence)?;
                Ok(Self::S3 {
                    region: super::process::required(get, "DURABLE_ACTORS_AWS_REGION")?,
                    role_arn: super::process::required(get, "DURABLE_ACTORS_AWS_ACTOR_ROLE_ARN")?,
                })
            }
            Some(other) => {
                anyhow::bail!("DURABLE_ACTORS_STORAGE_PROVIDER must be gcs or s3, not {other}")
            }
        }
    }
}

/// The control plane's own connection to its storage provider.
pub(super) enum CloudStorage {
    Gcs(Arc<GcsBucket>),
    S3(Box<AwsStorage>),
}

pub(super) struct AwsStorage {
    bucket: Arc<S3Bucket>,
    client: aws_sdk_s3::Client,
    sdk: aws_config::SdkConfig,
    region: String,
    role_arn: String,
}

impl CloudStorage {
    pub(super) async fn connect(config: &ControlPlaneStorageConfig) -> Result<Self> {
        Ok(match &config.provider {
            StorageProviderConfig::Gcs => {
                Self::Gcs(Arc::new(GcsBucket::new(&config.bucket).await?))
            }
            StorageProviderConfig::S3 { region, role_arn } => {
                let sdk = aws_config::defaults(aws_config::BehaviorVersion::latest())
                    .region(aws_config::Region::new(region.clone()))
                    .load()
                    .await;
                let client = aws_sdk_s3::Client::new(&sdk);
                Self::S3(Box::new(AwsStorage {
                    bucket: Arc::new(S3Bucket::new(&config.bucket, &client)?),
                    client,
                    sdk,
                    region: region.clone(),
                    role_arn: role_arn.clone(),
                }))
            }
        })
    }

    pub(super) fn authority(&self) -> Arc<dyn Bucket> {
        match self {
            Self::Gcs(bucket) => bucket.clone(),
            Self::S3(aws) => aws.bucket.clone(),
        }
    }

    /// Another bucket of the same provider, such as a Rapid archive.
    pub(super) fn bucket(&self, name: &str) -> Result<Arc<dyn Bucket>> {
        Ok(match self {
            Self::Gcs(authority) => Arc::new(GcsBucket::with_clients(name, authority.clients())?),
            Self::S3(aws) => Arc::new(S3Bucket::new(name, &aws.client)?),
        })
    }

    /// The ownership records' bucket, which only GCS installations keep.
    pub(super) fn ownership_bucket(&self) -> Result<Arc<dyn Bucket>> {
        match self {
            Self::Gcs(bucket) => Ok(bucket.clone()),
            Self::S3(_) => anyhow::bail!("S3 storage keeps ownership in PostgreSQL"),
        }
    }

    pub(super) async fn snapshots(
        &self,
        persistence: &crate::bucket::SnapshotStoreConfig,
        manifests: Option<Arc<dyn ManifestStore>>,
        stop: CancellationToken,
    ) -> Result<Arc<dyn SnapshotStore>> {
        let (Some((_, archive)), Some(manifests)) = (persistence.rapid_settings(), manifests)
        else {
            return Ok(Arc::new(BucketSnapshots(self.authority())));
        };
        Ok(match self {
            Self::Gcs(authority) => {
                RapidSnapshots::validate_gcs(persistence, authority.clients()).await?;
                Arc::new(RapidSnapshots::gcs(
                    persistence,
                    authority.clients(),
                    manifests,
                    stop,
                    None,
                )?)
            }
            Self::S3(aws) => Arc::new(s3::express::snapshots(
                persistence,
                Arc::new(S3Bucket::new(archive, &aws.client)?),
                manifests,
                Arc::new(s3::S3ExpressLogs(aws.client.clone())),
                stop,
                None,
            )?),
        })
    }

    pub(super) fn access(
        &self,
        config: &ControlPlaneStorageConfig,
        persistence: crate::bucket::SnapshotStoreConfig,
    ) -> Result<RuntimeAccess> {
        match self {
            Self::Gcs(_) => RuntimeAccess::new(
                BucketLocation::Gcs {
                    bucket: config.bucket.clone(),
                    artifact_bucket: config.artifact_bucket.clone(),
                },
                persistence,
            ),
            Self::S3(aws) => Ok(RuntimeAccess::s3(
                s3::AwsAccess::new(
                    config.bucket.clone(),
                    aws.region.clone(),
                    aws.role_arn.clone(),
                    Arc::new(s3::SdkAssumeRole::new(&aws.sdk)),
                    Arc::new(s3::S3ExpressLogs(aws.client.clone())),
                )?,
                config.artifact_bucket.clone(),
                persistence,
            )),
        }
    }

    pub(super) fn exports(&self, bucket: &str) -> Result<super::data::Exports> {
        match self {
            Self::Gcs(_) => super::data::Exports::gcs(bucket.into()),
            Self::S3(aws) => Ok(super::data::Exports::S3 {
                bucket: bucket.into(),
                client: aws.client.clone(),
            }),
        }
    }
}

/// The history sweep reads GCS Rapid buckets; Express buckets expire logs with lifecycle rules.
pub(super) fn sweeps(provider: &StorageProviderConfig) -> bool {
    matches!(provider, StorageProviderConfig::Gcs)
}
