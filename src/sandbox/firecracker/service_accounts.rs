use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use k8s_openapi::api::authentication::v1::{TokenReview, TokenReviewSpec, TokenReviewStatus};
use kube::{Api, api::PostParams};

pub(crate) const AUDIENCE: &str = "durable-actors-sandboxd";
/// The kubelet replaces a projected token well before it expires.
const REREAD_AFTER: Duration = Duration::from_secs(60);
const VERDICT_TTL: Duration = Duration::from_secs(60);
const MAX_VERDICTS: u64 = 1024;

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

    pub fn current(&self) -> Result<Arc<str>> {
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
    /// Keyed by the token's SHA-256, so no token is kept.
    verdicts: moka::future::Cache<[u8; 32], bool>,
}

impl TokenReviews {
    pub fn new(client: kube::Client, account: &str) -> Result<Self> {
        let (namespace, name) = account
            .split_once('/')
            .context("a service account is <namespace>/<name>")?;
        Ok(Self {
            api: Api::all(client),
            username: format!("system:serviceaccount:{namespace}:{name}"),
            verdicts: moka::future::Cache::builder()
                .max_capacity(MAX_VERDICTS)
                .time_to_live(VERDICT_TTL)
                .build(),
        })
    }

    pub async fn allows(&self, token: &str) -> Result<bool> {
        let key = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, token.as_bytes());
        let key: [u8; 32] = key.as_ref().try_into()?;
        self.verdicts
            .try_get_with(key, self.review(token))
            .await
            .map_err(|error| anyhow::anyhow!("token review failed: {error:#}"))
    }

    async fn review(&self, token: &str) -> Result<bool> {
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
#[path = "../../../tests/unit/sandbox/firecracker/service_accounts.rs"]
mod tests;
