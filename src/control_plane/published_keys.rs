//! The control plane's published keys, as a component outside it holds them: fetched when it
//! starts, again every ten minutes so rotations reach it, and ahead of time for a token signed
//! with a key it lacks.

use std::{
    sync::{Arc, RwLock, Weak},
    time::{Duration, Instant},
};

use anyhow::Result;
use async_trait::async_trait;

const REFRESH_INTERVAL: Duration = Duration::from_secs(600);
const RETRY_INTERVAL: Duration = Duration::from_secs(2);
/// Tokens that name unknown keys bring at most one fetch in this long.
const EARLY_REFRESH_INTERVAL: Duration = Duration::from_secs(30);

#[async_trait]
pub(crate) trait KeySource: Send + Sync {
    /// The control plane's key set, as JSON.
    async fn fetch(&self) -> Result<String>;
}

/// A verifier `V` built from the control plane's keys. There is none until the first fetch
/// succeeds, so its holder fails closed.
pub(crate) struct PublishedKeys<V> {
    verifier: RwLock<Option<V>>,
    fetch: Option<Fetch<V>>,
}

type Build<V> = Box<dyn Fn(&str) -> Result<V> + Send + Sync>;

struct Fetch<V> {
    source: Arc<dyn KeySource>,
    build: Build<V>,
    /// When the keys were last fetched early; held during the fetch, so a burst waits for one.
    early: tokio::sync::Mutex<Option<Instant>>,
}

impl<V: Send + Sync + 'static> PublishedKeys<V> {
    /// Fetches the keys until it has them, then every ten minutes.
    pub fn load(
        source: Arc<dyn KeySource>,
        build: impl Fn(&str) -> Result<V> + Send + Sync + 'static,
    ) -> Arc<Self> {
        let keys = Self::on_request(source, build);
        tokio::spawn(keep_fresh(Arc::downgrade(&keys)));
        keys
    }

    /// Fetches the keys only when [`Self::refresh_early`] asks.
    pub fn on_request(
        source: Arc<dyn KeySource>,
        build: impl Fn(&str) -> Result<V> + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            verifier: RwLock::new(None),
            fetch: Some(Fetch {
                source,
                build: Box::new(build),
                early: tokio::sync::Mutex::new(None),
            }),
        })
    }

    pub fn unloaded() -> Arc<Self> {
        Arc::new(Self {
            verifier: RwLock::new(None),
            fetch: None,
        })
    }

    pub fn fixed(verifier: V) -> Arc<Self> {
        Arc::new(Self {
            verifier: RwLock::new(Some(verifier)),
            fetch: None,
        })
    }

    pub fn set(&self, verifier: V) {
        *self.verifier.write().unwrap() = Some(verifier);
    }

    /// What `verify` makes of the verifier; `None` until the keys are loaded.
    pub fn with<T>(&self, verify: impl FnOnce(&V) -> T) -> Option<T> {
        self.verifier.read().unwrap().as_ref().map(verify)
    }

    /// Fetches the keys ahead of schedule for a token signed with a key they lack, so a rotation
    /// reaches the holder with the first token that uses it.
    pub async fn refresh_early(&self) {
        let Some(fetch) = &self.fetch else {
            return;
        };
        let mut early = fetch.early.lock().await;
        if early.is_some_and(|fetched| fetched.elapsed() < EARLY_REFRESH_INTERVAL) {
            return;
        }
        *early = Some(Instant::now());
        if let Err(error) = self.refresh(fetch).await {
            tracing::warn!(error = %format!("{error:#}"), "could not load control plane keys");
        }
    }

    async fn refresh(&self, fetch: &Fetch<V>) -> Result<()> {
        let verifier = (fetch.build)(&fetch.source.fetch().await?)?;
        self.set(verifier);
        Ok(())
    }
}

async fn keep_fresh<V: Send + Sync + 'static>(keys: Weak<PublishedKeys<V>>) {
    loop {
        let Some(keys) = keys.upgrade() else {
            return;
        };
        let Some(fetch) = &keys.fetch else {
            return;
        };
        let delay = match keys.refresh(fetch).await {
            Ok(()) => REFRESH_INTERVAL,
            Err(error) => {
                tracing::warn!(error = %format!("{error:#}"), "could not load control plane keys");
                RETRY_INTERVAL
            }
        };
        drop(keys);
        tokio::time::sleep(delay).await;
    }
}

/// The key set a control plane serves.
pub(crate) struct ControlPlaneKeySet {
    http: reqwest::Client,
    url: String,
}

impl ControlPlaneKeySet {
    pub fn of(control_plane_url: &str) -> Self {
        Self {
            http: reqwest::Client::new(),
            url: format!(
                "{}{}",
                control_plane_url.trim_end_matches('/'),
                super::JWKS_PATH
            ),
        }
    }
}

#[async_trait]
impl KeySource for ControlPlaneKeySet {
    async fn fetch(&self) -> Result<String> {
        Ok(self
            .http
            .get(&self.url)
            .timeout(Duration::from_secs(10))
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?)
    }
}
