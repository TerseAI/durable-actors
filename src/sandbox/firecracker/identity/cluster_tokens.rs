//! Checks the service-account token an agent shows against the keys the cluster signs such
//! tokens with: it must be for the agent's audience and bound to the pod the control plane listed.

use std::{collections::HashMap, sync::Arc};

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use jsonwebtoken::{
    Algorithm, DecodingKey, Validation, decode, decode_header, errors::ErrorKind, jwk::JwkSet,
};
use serde::Deserialize;

use super::TOKEN_AUDIENCE;
use crate::control_plane::published_keys::{KeySource, PublishedKeys};

const ALGORITHMS: [Algorithm; 5] = [
    Algorithm::RS256,
    Algorithm::RS384,
    Algorithm::RS512,
    Algorithm::ES256,
    Algorithm::ES384,
];

pub(crate) struct ClusterTokens(pub(super) Arc<PublishedKeys<ClusterTokenVerifier>>);

impl ClusterTokens {
    /// Fetches the cluster's keys from `source` now and every ten minutes.
    pub fn load(source: Arc<dyn KeySource>) -> Self {
        Self(PublishedKeys::load(source, ClusterTokenVerifier::new))
    }

    /// Whether the cluster signed `token` for `pod`. A token signed with a key the control plane
    /// lacks has the keys fetched before it is rejected, so a cluster's new key needs no restart.
    pub async fn verify(&self, token: &str, pod: &PodIdentity<'_>) -> Result<(), Rejected> {
        match self.check(token, pod) {
            Err(Rejected::NoKeys | Rejected::UnknownKey) => {
                self.0.refresh_early().await;
                self.check(token, pod)
            }
            checked => checked,
        }
    }

    fn check(&self, token: &str, pod: &PodIdentity<'_>) -> Result<(), Rejected> {
        self.0
            .with(|verifier| verifier.verify(token, pod))
            .unwrap_or(Err(Rejected::NoKeys))
    }
}

/// The pod a token must be bound to, as the control plane listed it.
pub(crate) struct PodIdentity<'a> {
    pub namespace: &'a str,
    pub name: &'a str,
    pub uid: &'a str,
    pub node: &'a str,
}

pub(crate) struct ClusterTokenVerifier {
    keys: HashMap<String, DecodingKey>,
}

impl ClusterTokenVerifier {
    pub fn new(keys_json: &str) -> Result<Self> {
        let published: JwkSet =
            serde_json::from_str(keys_json).context("parse the cluster's service-account keys")?;
        let keys: HashMap<String, DecodingKey> = published
            .keys
            .iter()
            .filter_map(|key| Some((key.common.key_id.clone()?, DecodingKey::from_jwk(key).ok()?)))
            .collect();
        ensure!(
            !keys.is_empty(),
            "the cluster published no usable service-account key"
        );
        Ok(Self { keys })
    }

    fn verify(&self, token: &str, pod: &PodIdentity<'_>) -> Result<(), Rejected> {
        let header = decode_header(token).map_err(|_| Rejected::Malformed)?;
        if !ALGORITHMS.contains(&header.alg) {
            return Err(Rejected::Malformed);
        }
        let key_id = header.kid.ok_or(Rejected::Malformed)?;
        let key = self.keys.get(&key_id).ok_or(Rejected::UnknownKey)?;
        let mut validation = Validation::new(header.alg);
        validation.set_audience(&[TOKEN_AUDIENCE]);
        let claims = decode::<Claims>(token, key, &validation)
            .map_err(|error| rejected(error.kind()))?
            .claims;
        claims.kubernetes.bound_to(pod)
    }
}

#[derive(Deserialize)]
struct Claims {
    #[serde(rename = "kubernetes.io")]
    kubernetes: Binding,
}

/// What the cluster bound a token to when it issued it.
#[derive(Deserialize)]
struct Binding {
    namespace: String,
    pod: Option<BoundPod>,
    node: Option<BoundNode>,
}

#[derive(Deserialize)]
struct BoundPod {
    name: String,
    uid: String,
}

#[derive(Deserialize)]
struct BoundNode {
    name: String,
}

impl Binding {
    fn bound_to(&self, pod: &PodIdentity<'_>) -> Result<(), Rejected> {
        let this_pod = self
            .pod
            .as_ref()
            .is_some_and(|bound| bound.name == pod.name && bound.uid == pod.uid);
        let this_node = self
            .node
            .as_ref()
            .is_none_or(|bound| bound.name == pod.node);
        match self.namespace == pod.namespace && this_pod && this_node {
            true => Ok(()),
            false => Err(Rejected::Pod),
        }
    }
}

/// Why a token is rejected. It is logged, so it holds nothing of the token.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Rejected {
    /// The cluster's keys are not fetched yet.
    NoKeys,
    Malformed,
    UnknownKey,
    Signature,
    Expired,
    Audience,
    /// The token is another pod's.
    Pod,
}

impl std::fmt::Display for Rejected {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let reason = match self {
            Self::NoKeys => "the cluster's keys are not loaded",
            Self::Malformed => "it is malformed",
            Self::UnknownKey => "it is signed with an unknown key",
            Self::Signature => "its signature is invalid",
            Self::Expired => "it has expired",
            Self::Audience => "it is for another audience",
            Self::Pod => "it is another pod's",
        };
        write!(formatter, "service-account token rejected: {reason}")
    }
}

impl std::error::Error for Rejected {}

fn rejected(error: &ErrorKind) -> Rejected {
    match error {
        ErrorKind::InvalidSignature => Rejected::Signature,
        ErrorKind::ExpiredSignature => Rejected::Expired,
        ErrorKind::InvalidAudience => Rejected::Audience,
        _ => Rejected::Malformed,
    }
}

/// The key set the cluster publishes for its service-account tokens, read through the
/// Kubernetes API, which every service account may do.
pub(crate) struct ClusterKeySet(kube::Client);

impl ClusterKeySet {
    pub fn of(client: kube::Client) -> Self {
        Self(client)
    }
}

#[async_trait]
impl KeySource for ClusterKeySet {
    async fn fetch(&self) -> Result<String> {
        let request = axum::http::Request::get("/openid/v1/jwks").body(Vec::new())?;
        self.0
            .request_text(request)
            .await
            .context("fetch the cluster's service-account keys")
    }
}
