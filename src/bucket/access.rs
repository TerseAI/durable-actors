use std::{path::PathBuf, time::Duration};

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use backon::{ExponentialBuilder, Retryable};
use reqsign_core::{ErrorKind, Granter, OsEnv, ProvideCredential, ProvideCredentialChain};
use reqsign_file_read_tokio::TokioFileRead;
use reqsign_google::{
    ClientSideCredentialAccessBoundaryGranter, Credential, CredentialAccessBoundaryGrant,
    CredentialAccessBoundaryPermissions as Permissions, EnvCredentialProvider,
    ServiceAccountTokenCredentialProvider, VmMetadataCredentialProvider,
};
use reqsign_http_send_reqwest::ReqwestHttpSend;
use serde::{Deserialize, Serialize};

/// Tokens expire with the intermediary credential, which expires with the source token. The
/// metadata server serves one source token until about 5 minutes before it expires, so the
/// library's 30-minute default would refuse to mint for much of each hour. Hosts refresh 60 s
/// before expiry.
const MINIMUM_TOKEN_LIFETIME: Duration = Duration::from_secs(120);

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct HostStorageConfig {
    pub bucket: BucketLocation,
    pub persistence: super::SnapshotStoreConfig,
    pub region: String,
    #[serde(flatten)]
    pub access: StorageAccess,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum BucketLocation {
    Gcs {
        bucket: String,
        artifact_bucket: String,
    },
    S3 {
        bucket: String,
        region: String,
        artifact_bucket: String,
    },
    File {
        directory: PathBuf,
    },
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StorageToken {
    pub access_token: String,
    pub expires_at_ms: u64,
}

/// One boundary spanning all of an actor's storage exceeds reqsign's 2,048-character limit once
/// identifiers and bucket names are long, so hosts hold two, each used by its own storage client.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StorageTokens {
    pub ownership: StorageToken,
    pub state: StorageToken,
}

/// A host's scoped storage credentials. GCS hosts read `tokens`, as hosts always have.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct StorageAccess {
    pub tokens: Option<StorageTokens>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aws: Option<super::s3::TemporaryCredentials>,
}

impl StorageAccess {
    pub(crate) fn expires_at_ms(&self) -> Option<u64> {
        let gcs = self.tokens.as_ref().map(|tokens| {
            tokens
                .ownership
                .expires_at_ms
                .min(tokens.state.expires_at_ms)
        });
        let aws = self.aws.as_ref().map(|aws| aws.expires_at_ms);
        gcs.into_iter().chain(aws).min()
    }
}

impl std::fmt::Debug for StorageToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StorageToken")
            .field("expires_at_ms", &self.expires_at_ms)
            .finish_non_exhaustive()
    }
}

// Scoped tokens are credentials to customer data, so each request mints a fresh one and nothing
// keeps it. They are minted locally (client-side Credential Access Boundaries) from an
// intermediary credential held only in this process's memory, so a launch costs no STS call.
pub(crate) struct RuntimeAccess {
    location: BucketLocation,
    token_source: Option<Box<dyn StorageTokenSource>>,
    aws: Option<super::s3::AwsAccess>,
    persistence: super::SnapshotStoreConfig,
}

impl RuntimeAccess {
    pub fn new(location: BucketLocation, persistence: super::SnapshotStoreConfig) -> Result<Self> {
        Ok(Self {
            token_source: match &location {
                BucketLocation::Gcs { .. } => Some(Box::new(ClientSideTokens::from_environment()?)),
                BucketLocation::S3 { .. } | BucketLocation::File { .. } => None,
            },
            aws: None,
            location,
            persistence,
        })
    }

    pub(crate) fn s3(
        aws: super::s3::AwsAccess,
        artifact_bucket: String,
        persistence: super::SnapshotStoreConfig,
    ) -> Self {
        Self {
            location: BucketLocation::S3 {
                bucket: aws.bucket().into(),
                region: aws.region().into(),
                artifact_bucket,
            },
            token_source: None,
            aws: Some(aws),
            persistence,
        }
    }

    pub(crate) fn validate_code(&self, code: &crate::bundle::ActorBundle) -> Result<()> {
        let (artifact_bucket, region) = match &self.location {
            BucketLocation::Gcs {
                artifact_bucket, ..
            } => (artifact_bucket, None),
            BucketLocation::S3 {
                artifact_bucket,
                region,
                ..
            } => (artifact_bucket, Some(region)),
            BucketLocation::File { .. } => anyhow::bail!("compiled bundles require cloud storage"),
        };
        ensure!(
            code.bucket == *artifact_bucket && code.region.as_ref() == region,
            "code artifact belongs to another bucket"
        );
        artifact_prefix(code)?;
        Ok(())
    }

    /// Signs or fences S3 Express log chunks for `actor`'s host.
    pub(crate) async fn express_log(
        &self,
        actor: &crate::actor::ActorKey,
        request: super::s3::ExpressLogRequest,
    ) -> Result<super::s3::ExpressLogReply> {
        let aws = self
            .aws
            .as_ref()
            .context("Express logs require S3 storage")?;
        super::s3::express::authorize(&request, actor, &self.persistence)?;
        aws.express_log(request).await
    }

    pub async fn bootstrap(
        &self,
        region: &str,
        actor: &crate::actor::ActorKey,
        code_snapshot: Option<&str>,
    ) -> Result<String> {
        Ok(serde_json::to_string(&HostStorageConfig {
            bucket: self.location.clone(),
            persistence: self.persistence.clone(),
            region: region.into(),
            access: self.issue(actor, code_snapshot).await?,
        })?)
    }

    pub async fn issue(
        &self,
        actor: &crate::actor::ActorKey,
        code_snapshot: Option<&str>,
    ) -> Result<StorageAccess> {
        let code = code_snapshot
            .map(crate::bundle::ActorBundle::decode)
            .transpose()?;
        if let Some(code) = &code {
            self.validate_code(code)?;
        }
        match &self.location {
            BucketLocation::Gcs { bucket, .. } => Ok(StorageAccess {
                tokens: Some(self.gcs_tokens(bucket, actor, code.as_ref()).await?),
                aws: None,
            }),
            BucketLocation::S3 { .. } => {
                let aws = self.aws.as_ref().context("AWS credential issuer missing")?;
                let prefix = code.as_ref().map(artifact_prefix).transpose()?;
                let artifacts = code
                    .as_ref()
                    .zip(prefix.as_deref())
                    .map(|(code, prefix)| (code.bucket.as_str(), prefix));
                Ok(StorageAccess {
                    tokens: None,
                    aws: Some(aws.issue(actor, &self.persistence, artifacts).await?),
                })
            }
            BucketLocation::File { .. } => Ok(StorageAccess::default()),
        }
    }

    async fn gcs_tokens(
        &self,
        bucket: &str,
        actor: &crate::actor::ActorKey,
        code: Option<&crate::bundle::ActorBundle>,
    ) -> Result<StorageTokens> {
        let artifact_bucket = code.map(|code| code.bucket.as_str());
        let scopes = scopes(bucket, &self.persistence, artifact_bucket, actor, code)?;
        let source = self
            .token_source
            .as_ref()
            .context("storage token issuer missing")?;
        let (ownership, state) =
            tokio::try_join!(source.issue(&scopes.ownership), source.issue(&scopes.state))?;
        Ok(StorageTokens { ownership, state })
    }
}

#[async_trait]
trait StorageTokenSource: Send + Sync {
    async fn issue(&self, rules: &[Rule]) -> Result<StorageToken>;
}

struct ClientSideTokens {
    granter: Granter<Credential>,
    boundaries: ClientSideCredentialAccessBoundaryGranter,
}

impl ClientSideTokens {
    /// Signs in with the service-account key named by `GOOGLE_APPLICATION_CREDENTIALS`, or
    /// otherwise through the metadata server (Workload Identity on GKE).
    fn from_environment() -> Result<Self> {
        let context = reqsign_core::Context::new()
            .with_http_send(ReqwestHttpSend::new(
                reqwest::Client::builder()
                    .timeout(Duration::from_secs(5))
                    .build()?,
            ))
            .with_file_read(TokioFileRead)
            .with_env(OsEnv);
        let source = ProvideCredentialChain::new()
            .push(ServiceAccountTokenCredentialProvider::from_provider(
                EnvCredentialProvider::new(),
            ))
            .push(VmMetadataCredentialProvider::new());
        Ok(Self::new(context, source))
    }

    fn new(
        context: reqsign_core::Context,
        source: impl ProvideCredential<Credential = Credential> + 'static,
    ) -> Self {
        // Never granted: each issue swaps in the actor's grant, and an empty bucket name fails
        // validation. Clones share the source token and intermediary caches.
        let boundaries = ClientSideCredentialAccessBoundaryGranter::new(
            CredentialAccessBoundaryGrant::for_bucket("", Permissions::OBJECT_VIEWER),
        )
        .with_minimum_token_lifetime(MINIMUM_TOKEN_LIFETIME);
        Self {
            granter: Granter::new(context, source, boundaries.clone()),
            boundaries,
        }
    }
}

#[async_trait]
impl StorageTokenSource for ClientSideTokens {
    async fn issue(&self, rules: &[Rule]) -> Result<StorageToken> {
        let granter = self
            .granter
            .clone()
            .with_credential_granter(self.boundaries.clone().with_grant(grant(rules)?));
        let mut attempt = 1;
        let credential = (|| granter.grant(None))
            .retry(
                ExponentialBuilder::default()
                    .with_min_delay(Duration::from_millis(250))
                    .with_max_times(3)
                    .with_jitter(),
            )
            .when(reqsign_core::Error::is_retryable)
            .adjust(|error, delay| throttled_delay(error.kind(), delay))
            .notify(|error, delay| {
                attempt += 1;
                tracing::warn!(attempt, %error, delay_ms = delay.as_millis(),
                    "retrying scoped GCS credential grant");
            })
            .await?;
        storage_token(credential.token.context("GCS credential has no token")?)
    }
}

/// A 429 means the project-wide STS quota is exhausted, so retrying on the transient
/// schedule only adds to the next rejection.
fn throttled_delay(kind: ErrorKind, delay: Option<Duration>) -> Option<Duration> {
    delay.map(|delay| match kind {
        ErrorKind::RateLimited => delay + Duration::from_secs(1),
        _ => delay,
    })
}

fn storage_token(token: reqsign_google::Token) -> Result<StorageToken> {
    let expires_at = token.expires_at.context("GCS credential has no expiry")?;
    Ok(StorageToken {
        access_token: token.access_token,
        expires_at_ms: expires_at
            .as_system_time()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis()
            .try_into()?,
    })
}

fn grant(rules: &[Rule]) -> Result<CredentialAccessBoundaryGrant> {
    let (first, rest) = rules
        .split_first()
        .context("credential boundary has no rules")?;
    Ok(rest.iter().fold(
        CredentialAccessBoundaryGrant::for_object_prefix(
            &first.bucket,
            &first.prefix,
            first.permissions,
        ),
        |grant, rule| grant.with_object_prefix_rule(&rule.bucket, &rule.prefix, rule.permissions),
    ))
}

/// Grants `permissions` on the objects in `bucket` whose names start with `prefix`, including
/// listing them.
#[derive(Debug, Clone, PartialEq)]
struct Rule {
    bucket: String,
    prefix: String,
    permissions: Permissions,
}

/// The rules behind each of [`StorageTokens`].
#[derive(Debug, Clone, PartialEq)]
struct Scopes {
    ownership: Vec<Rule>,
    state: Vec<Rule>,
}

fn scopes(
    bucket: &str,
    persistence: &super::SnapshotStoreConfig,
    artifact_bucket: Option<&str>,
    actor: &crate::actor::ActorKey,
    code: Option<&crate::bundle::ActorBundle>,
) -> Result<Scopes> {
    // Owner paths end in `<base64url id>.json`, and base64url has no `.`, so this prefix matches
    // only this actor's owner object.
    let mut ownership = vec![rule(
        bucket,
        crate::storage_paths::owner(&actor.storage_key())?,
        Permissions::OBJECT_USER,
    )];
    if let Some(code) = code {
        ensure!(
            Some(code.bucket.as_str()) == artifact_bucket,
            "code artifact belongs to another bucket"
        );
        ownership.push(rule(
            &code.bucket,
            artifact_prefix(code)?,
            Permissions::OBJECT_VIEWER,
        ));
    }
    Ok(Scopes {
        ownership,
        state: state_rules(bucket, persistence, actor)?,
    })
}

fn state_rules(
    bucket: &str,
    persistence: &super::SnapshotStoreConfig,
    actor: &crate::actor::ActorKey,
) -> Result<Vec<Rule>> {
    let snapshots = Permissions::OBJECT_VIEWER | Permissions::OBJECT_CREATOR;
    let prefix = crate::storage_paths::snapshots(actor)?;
    Ok(match persistence {
        super::SnapshotStoreConfig::Local => vec![rule(bucket, prefix, snapshots)],
        super::SnapshotStoreConfig::Rapid {
            archive_bucket,
            buckets,
            ..
        } => {
            let logs = super::rapid::log_prefix(actor)?;
            let prefix = super::rapid::object_name(&prefix)?;
            std::iter::once(rule(archive_bucket, prefix, snapshots))
                .chain(buckets.iter().map(|placement| {
                    rule(&placement.bucket, logs.clone(), Permissions::OBJECT_USER)
                }))
                .collect()
        }
    })
}

fn rule(bucket: &str, prefix: String, permissions: Permissions) -> Rule {
    Rule {
        bucket: bucket.into(),
        prefix,
        permissions,
    }
}

pub(crate) fn artifact_prefix(code: &crate::bundle::ActorBundle) -> Result<String> {
    let root = format!("{}artifacts/", crate::storage_paths::ROOT);
    let first = code.files.first().context("code artifact is empty")?;
    let relative = first
        .object
        .strip_prefix(&root)
        .context("invalid artifact location")?;
    let (deployment, _) = relative
        .split_once('/')
        .context("artifact deployment missing")?;
    uuid::Uuid::parse_str(deployment).context("invalid artifact deployment")?;
    let prefix = format!("{root}{deployment}/");
    ensure!(
        code.files
            .iter()
            .all(|file| file.object == format!("{prefix}{}", file.path)),
        "code files must belong to one artifact deployment"
    );
    Ok(prefix)
}

#[cfg(test)]
#[path = "../../tests/unit/bucket/access.rs"]
mod tests;
