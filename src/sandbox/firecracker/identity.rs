//! Which certificate each agent serves with. An agent makes its key as it starts, so nothing says
//! beforehand which certificate is its own. The control plane has the agent prove it: over a
//! connection that accepts only the certificate the agent presented, the agent shows the
//! service-account token of its pod, which the cluster signed for the pod the control plane
//! listed. From then on that certificate is the only one accepted for the pod.

use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use super::agents::Agent;
use crate::control_plane::{
    ActorJwtIssuer,
    agent_ticket::{self, AgentRequest},
};

mod cluster_tokens;
mod introductions;

pub(crate) use cluster_tokens::{ClusterKeySet, ClusterTokens, PodIdentity};
pub(crate) use introductions::TlsIntroductions;

/// The audience of the service-account token an agent shows for its pod.
pub(crate) const TOKEN_AUDIENCE: &str = "durable-actors-firecracker-agent";
pub(crate) const IDENTITY_PATH: &str = "/identity";

pub(crate) struct AgentIdentities {
    introductions: Arc<dyn Introductions>,
    tokens: ClusterTokens,
    namespace: String,
    /// Proven connections, by pod UID.
    pinned: Mutex<HashMap<String, Pinned>>,
}

impl AgentIdentities {
    pub fn new(
        introductions: Arc<dyn Introductions>,
        tokens: ClusterTokens,
        namespace: String,
    ) -> Self {
        Self {
            introductions,
            tokens,
            namespace,
            pinned: Mutex::default(),
        }
    }

    /// The connection to `agent`, which proves its certificate on the first contact with its pod.
    pub async fn pinned(&self, agent: &Agent) -> Result<Pinned> {
        if let Some(pinned) = self.pinned.lock().unwrap().get(&agent.uid) {
            return Ok(pinned.clone());
        }
        let pinned = self.introduce(agent).await.with_context(|| {
            format!(
                "Firecracker agent {} did not prove its certificate",
                agent.name
            )
        })?;
        tracing::info!(event = "firecracker_agent_certificate_pinned", pod = %agent.name,
            node = %agent.node, "Firecracker agent proved its certificate");
        let mut proven = self.pinned.lock().unwrap();
        Ok(proven.entry(agent.uid.clone()).or_insert(pinned).clone())
    }

    async fn introduce(&self, agent: &Agent) -> Result<Pinned> {
        let pinned = self.introductions.meet(agent).await?;
        let token = self.introductions.proof(&pinned).await?;
        let pod = PodIdentity {
            namespace: &self.namespace,
            name: &agent.name,
            uid: &agent.uid,
            node: &agent.node,
        };
        self.tokens.verify(&token, &pod).await?;
        Ok(pinned)
    }

    /// An agent that restarts in its pod serves a new certificate, which it proves again.
    pub fn forget(&self, agent: &Agent) {
        self.pinned.lock().unwrap().remove(&agent.uid);
    }

    /// Drops the connections of pods that are gone.
    pub fn keep<'a>(&self, listed: impl Iterator<Item = &'a Agent>) {
        let listed: HashSet<&str> = listed.map(|agent| agent.uid.as_str()).collect();
        self.pinned
            .lock()
            .unwrap()
            .retain(|uid, _| listed.contains(uid.as_str()));
    }
}

/// A connection to one agent that accepts only the certificate the agent presented.
#[derive(Clone)]
pub(crate) struct Pinned {
    client: reqwest::Client,
    node: String,
    origin: String,
    /// The certificate's SHA-256, which the agent's tickets name.
    certificate: String,
}

impl Pinned {
    /// Trusts `certificate`, and nothing else, for the agent of `node` at `address`.
    pub fn trusting(certificate: &[u8], node: &str, address: SocketAddr) -> Result<Self> {
        let client = reqwest::Client::builder()
            .tls_certs_only([reqwest::Certificate::from_der(certificate)?])
            .resolve(node, address)
            .https_only(true)
            .connect_timeout(Duration::from_secs(1))
            .timeout(Duration::from_secs(120))
            .build()?;
        Ok(Self {
            client,
            node: node.into(),
            origin: format!("https://{node}:{}", address.port()),
            certificate: agent_ticket::sha256(certificate),
        })
    }

    /// A request to the agent with the ticket it takes for exactly this method, path and body.
    pub fn request(
        &self,
        issuer: &ActorJwtIssuer,
        method: reqwest::Method,
        path: &str,
        body: impl Into<bytes::Bytes>,
    ) -> Result<reqwest::RequestBuilder> {
        let body = body.into();
        let ticket = issuer.issue_agent_ticket(&AgentRequest {
            node: &self.node,
            certificate: &self.certificate,
            method: method.as_str(),
            path,
            body: &body,
        })?;
        let request = self
            .client
            .request(method, format!("{}{path}", self.origin))
            .bearer_auth(ticket);
        Ok(match body.is_empty() {
            true => request,
            false => request
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body),
        })
    }
}

/// How the control plane meets an agent it holds no certificate for.
#[async_trait]
pub(crate) trait Introductions: Send + Sync {
    /// A connection to `agent` that accepts only the certificate it presents now.
    async fn meet(&self, agent: &Agent) -> Result<Pinned>;

    /// The service-account token the agent behind `pinned` shows for its pod.
    async fn proof(&self, pinned: &Pinned) -> Result<String>;
}

/// What an agent answers a request for its identity with. It holds a credential, so it has no
/// `Debug`.
#[derive(Serialize, Deserialize)]
pub(crate) struct IdentityProof {
    pub token: String,
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/firecracker/identity.rs"]
pub(super) mod tests;
