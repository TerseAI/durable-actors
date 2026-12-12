use std::{path::PathBuf, sync::Arc};

use anyhow::{Context, Result};
use async_trait::async_trait;
use k8s_openapi::api::authentication::v1::{TokenReview, TokenReviewSpec, TokenReviewStatus};
use kube::{Api, api::PostParams};

use super::{Credentials, Verifier};

pub(crate) const AUDIENCE: &str = "durable-actors-sandboxd";

pub(crate) struct ProjectedToken(pub PathBuf);

impl Credentials for ProjectedToken {
    fn current(&self) -> Result<Arc<str>> {
        let token = std::fs::read_to_string(&self.0)
            .with_context(|| format!("read {}", self.0.display()))?;
        Ok(token.trim().into())
    }
}

pub(crate) struct TokenReviews {
    api: Api<TokenReview>,
    username: String,
}

impl TokenReviews {
    pub fn new(client: kube::Client, username: String) -> Self {
        Self {
            api: Api::all(client),
            username,
        }
    }
}

#[async_trait]
impl Verifier for TokenReviews {
    async fn allows(&self, token: &str) -> Result<bool> {
        let review = TokenReview {
            spec: TokenReviewSpec {
                token: Some(token.to_owned()),
                audiences: Some(vec![AUDIENCE.to_owned()]),
            },
            ..Default::default()
        };
        let reviewed = self.api.create(&PostParams::default(), &review).await?;
        Ok(reviewed
            .status
            .is_some_and(|status| admitted(&status, &self.username)))
    }
}

pub(crate) fn admitted(status: &TokenReviewStatus, username: &str) -> bool {
    let user = status
        .user
        .as_ref()
        .and_then(|user| user.username.as_deref());
    let audiences = status.audiences.as_deref().unwrap_or_default();
    status.authenticated == Some(true)
        && user == Some(username)
        && audiences.iter().any(|audience| audience == AUDIENCE)
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/caller_identity/kubernetes.rs"]
mod tests;
