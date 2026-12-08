use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use aws_sdk_sts::config::{retry::RetryConfig, timeout::TimeoutConfig};
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::{ExpressLogReply, ExpressLogRequest, ExpressLogs};
use crate::{actor::ActorKey, bucket::SnapshotStoreConfig, clock::Clock as _};

/// AWS caps an inline session policy at 2,048 characters.
const POLICY_LIMIT: usize = 2_048;
const ISSUANCE_TIMEOUT: Duration = Duration::from_secs(10);
const SESSION_SECONDS: i32 = 900;

/// Issues each actor host credentials for its own state and its deployment's code, by assuming
/// the actor role with a session policy that narrows it to those prefixes.
pub(crate) struct AwsAccess {
    bucket: String,
    region: String,
    role_arn: String,
    sts: Arc<dyn AssumeRole>,
    express: Arc<dyn ExpressLogs>,
}

impl AwsAccess {
    pub(crate) fn new(
        bucket: String,
        region: String,
        role_arn: String,
        sts: Arc<dyn AssumeRole>,
        express: Arc<dyn ExpressLogs>,
    ) -> Result<Self> {
        validate_role(&role_arn)?;
        bucket_arn(&bucket)?;
        Ok(Self {
            bucket,
            region,
            role_arn,
            sts,
            express,
        })
    }

    pub(crate) fn bucket(&self) -> &str {
        &self.bucket
    }

    pub(crate) fn region(&self) -> &str {
        &self.region
    }

    pub(crate) async fn issue(
        &self,
        actor: &ActorKey,
        persistence: &SnapshotStoreConfig,
        artifacts: Option<(&str, &str)>,
    ) -> Result<TemporaryCredentials> {
        let snapshots = crate::storage_paths::snapshots(actor)?;
        let policy = match persistence.rapid_settings() {
            Some((_, archive)) => session_policy(
                archive,
                &crate::bucket::rapid::object_name(&snapshots)?,
                artifacts,
            ),
            None => session_policy(&self.bucket, &snapshots, artifacts),
        }?;
        let request = AssumeRoleRequest {
            role_arn: self.role_arn.clone(),
            session_name: format!("actor-{}", uuid::Uuid::new_v4().simple()),
            policy,
        };
        let credentials = tokio::time::timeout(ISSUANCE_TIMEOUT, self.sts.assume_role(request))
            .await
            .context("AWS credential issuance timed out")??;
        let now = crate::clock::SystemClock.now_ms()?;
        ensure!(
            credentials.expires_at_ms > now + 120_000,
            "AWS credentials expire too soon"
        );
        Ok(credentials)
    }

    pub(crate) async fn express_log(&self, request: ExpressLogRequest) -> Result<ExpressLogReply> {
        self.express.handle(request).await
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TemporaryCredentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: String,
    pub expires_at_ms: u64,
}

impl std::fmt::Debug for TemporaryCredentials {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TemporaryCredentials")
            .field("expires_at_ms", &self.expires_at_ms)
            .finish_non_exhaustive()
    }
}

#[async_trait]
pub(crate) trait AssumeRole: Send + Sync {
    async fn assume_role(&self, request: AssumeRoleRequest) -> Result<TemporaryCredentials>;
}

pub(crate) struct AssumeRoleRequest {
    pub role_arn: String,
    pub session_name: String,
    pub policy: String,
}

pub(crate) struct SdkAssumeRole(aws_sdk_sts::Client);

impl SdkAssumeRole {
    pub(crate) fn new(config: &aws_config::SdkConfig) -> Self {
        let timeouts = TimeoutConfig::builder()
            .connect_timeout(Duration::from_secs(2))
            .operation_attempt_timeout(Duration::from_secs(5))
            .operation_timeout(ISSUANCE_TIMEOUT)
            .build();
        let retries = RetryConfig::standard()
            .with_max_attempts(3)
            .with_initial_backoff(Duration::from_millis(100))
            .with_max_backoff(Duration::from_secs(1));
        Self(aws_sdk_sts::Client::from_conf(
            aws_sdk_sts::config::Builder::from(config)
                .timeout_config(timeouts)
                .retry_config(retries)
                .build(),
        ))
    }
}

#[async_trait]
impl AssumeRole for SdkAssumeRole {
    async fn assume_role(&self, request: AssumeRoleRequest) -> Result<TemporaryCredentials> {
        let response = self
            .0
            .assume_role()
            .role_arn(request.role_arn)
            .role_session_name(request.session_name)
            .policy(request.policy)
            .duration_seconds(SESSION_SECONDS)
            .send()
            .await?;
        let credentials = response.credentials.context("AWS credentials missing")?;
        Ok(TemporaryCredentials {
            access_key_id: credentials.access_key_id,
            secret_access_key: credentials.secret_access_key,
            session_token: credentials.session_token,
            expires_at_ms: u64::try_from(credentials.expiration.to_millis()?)?,
        })
    }
}

/// Read and create objects under the state prefix, list only that prefix, and read the
/// deployment's code. A session policy only narrows the role, so it needs no denials.
pub(crate) fn session_policy(
    bucket: &str,
    prefix: &str,
    artifacts: Option<(&str, &str)>,
) -> Result<String> {
    let mut statements = vec![
        json!({"Effect": "Allow",
            "Action": ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload"],
            "Resource": format!("{}*", object_arn(bucket, prefix)?)}),
        json!({"Effect": "Allow", "Action": "s3:ListBucket", "Resource": bucket_arn(bucket)?,
            "Condition": {"StringLike": {"s3:prefix": format!("{prefix}*")}}}),
    ];
    if let Some((bucket, prefix)) = artifacts {
        statements.push(json!({"Effect": "Allow", "Action": "s3:GetObject",
            "Resource": format!("{}*", object_arn(bucket, prefix)?)}));
    }
    let policy = serde_json::to_string(&json!({"Version": "2012-10-17", "Statement": statements}))?;
    ensure!(
        policy.is_ascii() && policy.len() <= POLICY_LIMIT,
        "AWS session policy exceeds {POLICY_LIMIT} characters"
    );
    Ok(policy)
}

fn bucket_arn(bucket: &str) -> Result<String> {
    ensure!(
        (3..=63).contains(&bucket.len())
            && bucket.bytes().all(|byte| byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || matches!(byte, b'.' | b'-'))
            && bucket.as_bytes()[0].is_ascii_alphanumeric()
            && bucket.as_bytes()[bucket.len() - 1].is_ascii_alphanumeric(),
        "invalid AWS storage bucket"
    );
    Ok(format!("arn:aws:s3:::{bucket}"))
}

fn object_arn(bucket: &str, prefix: &str) -> Result<String> {
    ensure!(
        !prefix.is_empty()
            && prefix.is_ascii()
            && !prefix
                .chars()
                .any(|c| c.is_ascii_control() || matches!(c, '*' | '?' | '$')),
        "invalid AWS storage prefix"
    );
    Ok(format!("{}/{prefix}", bucket_arn(bucket)?))
}

fn validate_role(role: &str) -> Result<()> {
    let (account, path) = role
        .strip_prefix("arn:aws:iam::")
        .and_then(|rest| rest.split_once(":role/"))
        .context("invalid AWS actor role")?;
    ensure!(
        account.len() == 12
            && account.bytes().all(|byte| byte.is_ascii_digit())
            && !path.is_empty()
            && path
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"/+=,.@_-".contains(&byte)),
        "invalid AWS actor role"
    );
    Ok(())
}

#[cfg(test)]
#[path = "../../../tests/unit/bucket/s3/access.rs"]
mod tests;
