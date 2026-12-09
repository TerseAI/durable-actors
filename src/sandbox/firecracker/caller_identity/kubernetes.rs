use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use async_trait::async_trait;
use k8s_openapi::api::authentication::v1::{TokenReview, TokenReviewSpec, TokenReviewStatus};
use kube::{Api, api::PostParams};

use super::{Credentials, Verifier};

pub(crate) const AUDIENCE: &str = "durable-actors-sandboxd";
/// The kubelet replaces a projected token well before it expires.
const REREAD_AFTER: Duration = Duration::from_secs(60);

pub(crate) struct ProjectedToken {
    path: PathBuf,
    read: Mutex<Option<(Instant, Arc<str>)>>,
}

impl ProjectedToken {
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            read: Mutex::default(),
        }
    }
}

impl Credentials for ProjectedToken {
    fn current(&self) -> Result<Arc<str>> {
        let mut read = self.read.lock().unwrap();
        if let Some((at, token)) = read.as_ref()
            && at.elapsed() < REREAD_AFTER
        {
            return Ok(token.clone());
        }
        let token: Arc<str> = std::fs::read_to_string(&self.path)
            .with_context(|| format!("read {}", self.path.display()))?
            .trim()
            .into();
        *read = Some((Instant::now(), token.clone()));
        Ok(token)
    }
}

pub(crate) struct TokenReviews {
    api: Api<TokenReview>,
    username: String,
}

impl TokenReviews {
    pub fn new(client: kube::Client, account: &str) -> Result<Self> {
        let (namespace, name) = account
            .split_once('/')
            .context("a service account is <namespace>/<name>")?;
        Ok(Self {
            api: Api::all(client),
            username: format!("system:serviceaccount:{namespace}:{name}"),
        })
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
