use std::{
    sync::{Arc, RwLock, Weak},
    time::Duration,
};

use anyhow::{Context, Result};

use crate::control_plane::{
    ActorJwtVerifier, ActorPrincipal, ActorTokenPurpose, handoff_ticket::HandoffTicketVerifier,
};

const REFRESH_INTERVAL: Duration = Duration::from_secs(600);
const RETRY_INTERVAL: Duration = Duration::from_secs(2);

pub(super) struct VerifierConfig {
    pub jwks_url: String,
    pub issuer: String,
    pub audience: String,
    pub max_lifetime: Duration,
}

/// Verifies host JWTs and handoff tickets with the control plane's published keys, refetched so
/// rotations reach running nodes. Requests fail closed until the first fetch succeeds.
pub(super) struct HostTokens {
    verifier: RwLock<Option<Verifiers>>,
}

struct Verifiers {
    hosts: ActorJwtVerifier,
    handoffs: Option<HandoffTicketVerifier>,
}

impl HostTokens {
    pub fn load(config: VerifierConfig) -> Arc<Self> {
        let tokens = Arc::new(Self {
            verifier: RwLock::new(None),
        });
        tokio::spawn(refresh(Arc::downgrade(&tokens), config));
        tokens
    }

    /// The local runtime's verifier, which has no other nodes to hand databases to.
    pub fn fixed(hosts: ActorJwtVerifier) -> Arc<Self> {
        Arc::new(Self {
            verifier: RwLock::new(Some(Verifiers {
                hosts,
                handoffs: None,
            })),
        })
    }

    pub fn verify(&self, authorization: &str) -> Result<ActorPrincipal> {
        self.with(|verifiers| verifiers.hosts.authenticate_authorization(authorization))
    }

    pub fn verify_handoff(&self, authorization: &str) -> Result<()> {
        self.with(|verifiers| {
            verifiers
                .handoffs
                .as_ref()
                .context("handoffs are off here")?
                .verify(authorization)
        })
    }

    fn with<T>(&self, verify: impl FnOnce(&Verifiers) -> Result<T>) -> Result<T> {
        verify(
            self.verifier
                .read()
                .map_err(|_| anyhow::anyhow!("host token verifier poisoned"))?
                .as_ref()
                .context("control plane keys are not loaded")?,
        )
    }
}

async fn refresh(tokens: Weak<HostTokens>, config: VerifierConfig) {
    let http = reqwest::Client::new();
    loop {
        let fetched = fetch(&http, &config).await;
        let Some(tokens) = tokens.upgrade() else {
            return;
        };
        let delay = match fetched {
            Ok(verifier) => {
                *tokens.verifier.write().unwrap() = Some(verifier);
                REFRESH_INTERVAL
            }
            Err(error) => {
                tracing::warn!(error = %format!("{error:#}"), "could not load control plane keys");
                RETRY_INTERVAL
            }
        };
        drop(tokens);
        tokio::time::sleep(delay).await;
    }
}

async fn fetch(http: &reqwest::Client, config: &VerifierConfig) -> Result<Verifiers> {
    let keys = http
        .get(&config.jwks_url)
        .timeout(Duration::from_secs(10))
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    let handoffs = HandoffTicketVerifier::new(
        serde_json::from_str(&keys)?,
        config.issuer.clone(),
        &config.audience,
    );
    Ok(Verifiers {
        hosts: ActorJwtVerifier::for_scope(
            keys,
            config.issuer.clone(),
            config.audience.clone(),
            ActorTokenPurpose::ControlPlane,
            config.max_lifetime,
        )?,
        handoffs: Some(handoffs),
    })
}
