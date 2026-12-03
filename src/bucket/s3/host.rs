use std::sync::{Arc, RwLock};

use aws_credential_types::{
    Credentials,
    provider::{ProvideCredentials, error::CredentialsError, future},
};

use super::TemporaryCredentials;
use crate::bucket::access::StorageAccess;

/// Stops AWS clients in actor code from reading the node's instance credentials.
pub(crate) const EXECUTOR_ENVIRONMENT: &[(&str, &str)] = &[("AWS_EC2_METADATA_DISABLED", "true")];

/// Variables through which AWS clients in actor code could find the host's credentials.
pub(crate) fn is_credential_variable(name: &str) -> bool {
    name.starts_with("AWS_") && name != "AWS_EC2_METADATA_DISABLED"
        || matches!(name, "BOTO_CONFIG" | "BOTO_PATH")
}

/// An S3 client that signs with `credentials` alone, never the environment's.
pub(crate) fn client(
    region: &str,
    credentials: impl ProvideCredentials + 'static,
) -> aws_sdk_s3::Client {
    aws_sdk_s3::Client::from_conf(
        aws_sdk_s3::Config::builder()
            .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
            .region(aws_sdk_s3::config::Region::new(region.to_owned()))
            .credentials_provider(credentials)
            .build(),
    )
}

/// A host's AWS credentials as its control plane last refreshed them.
#[derive(Clone)]
pub(crate) struct SharedCredentials(pub Arc<RwLock<StorageAccess>>);

impl std::fmt::Debug for SharedCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SharedCredentials")
    }
}

impl ProvideCredentials for SharedCredentials {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        let access = self.0.read().unwrap();
        future::ProvideCredentials::ready(match &access.aws {
            Some(credentials) => Ok(credentials.into()),
            None => Err(CredentialsError::not_loaded("AWS credentials missing")),
        })
    }
}

impl From<&TemporaryCredentials> for Credentials {
    fn from(credentials: &TemporaryCredentials) -> Self {
        Credentials::new(
            &credentials.access_key_id,
            &credentials.secret_access_key,
            Some(credentials.session_token.clone()),
            Some(
                std::time::UNIX_EPOCH + std::time::Duration::from_millis(credentials.expires_at_ms),
            ),
            "durable-actors-host",
        )
    }
}
