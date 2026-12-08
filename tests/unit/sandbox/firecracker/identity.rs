use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use aws_lc_rs::{
    rand::SystemRandom,
    signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use serde_json::{Value, json};

use super::{
    cluster_tokens::{ClusterTokenVerifier, Rejected},
    *,
};
use crate::control_plane::published_keys::{KeySource, PublishedKeys};

pub(crate) const NAMESPACE: &str = "actors";
const KEY_ID: &str = "cluster-key";

#[tokio::test]
async fn an_agent_that_shows_its_pods_token_is_met_once() -> Result<()> {
    let cluster = Cluster::new()?;
    let shown = Shown::new(cluster.pod_token("agent-x", "uid-1")?);
    let identities = identities(&cluster, shown.clone())?;

    identities.pinned(&agent()).await?;
    identities.pinned(&agent()).await?;

    assert_eq!(shown.met.load(Ordering::Relaxed), 1);
    Ok(())
}

#[tokio::test]
async fn an_agent_that_shows_another_pods_token_is_never_trusted() -> Result<()> {
    let cluster = Cluster::new()?;
    let shown = Shown::new(cluster.pod_token("agent-x", "uid-2")?);
    let identities = identities(&cluster, shown.clone())?;

    for _ in 0..2 {
        let error = identities.pinned(&agent()).await.err().unwrap();
        assert_eq!(error.downcast_ref::<Rejected>(), Some(&Rejected::Pod));
    }

    assert_eq!(shown.met.load(Ordering::Relaxed), 2);
    Ok(())
}

#[tokio::test]
async fn an_agent_proves_its_certificate_again_once_forgotten_or_gone() -> Result<()> {
    let cluster = Cluster::new()?;
    let shown = Shown::new(cluster.pod_token("agent-x", "uid-1")?);
    let identities = identities(&cluster, shown.clone())?;
    let agent = agent();

    identities.pinned(&agent).await?;
    identities.forget(&agent);
    identities.pinned(&agent).await?;
    identities.keep([&agent].into_iter());
    identities.pinned(&agent).await?;
    assert_eq!(shown.met.load(Ordering::Relaxed), 2);

    identities.keep(std::iter::empty());
    identities.pinned(&agent).await?;
    assert_eq!(shown.met.load(Ordering::Relaxed), 3);
    Ok(())
}

#[tokio::test]
async fn only_a_token_the_cluster_signed_for_the_agents_audience_and_time_is_taken() -> Result<()> {
    let (cluster, another) = (Cluster::new()?, Cluster::new()?);
    let tokens = cluster.tokens()?;
    let pod = pod();
    let claims = |audience: &str, expires: u64| json!({"aud": [audience], "exp": expires, "kubernetes.io": bound("agent-x", "uid-1")});
    let now = unix_seconds();

    let rejected = |token: String| {
        let (tokens, pod) = (&tokens, &pod);
        async move { tokens.verify(&token, pod).await.unwrap_err() }
    };
    assert_eq!(
        rejected(cluster.token(KEY_ID, claims("https://kubernetes.default.svc", now + 600))?).await,
        Rejected::Audience
    );
    assert_eq!(
        rejected(cluster.token(KEY_ID, claims(TOKEN_AUDIENCE, now - 600))?).await,
        Rejected::Expired
    );
    assert_eq!(
        rejected(another.pod_token("agent-x", "uid-1")?).await,
        Rejected::Signature
    );
    assert_eq!(
        rejected(cluster.token("another-key", claims(TOKEN_AUDIENCE, now + 600))?).await,
        Rejected::UnknownKey
    );
    Ok(())
}

#[tokio::test]
async fn a_token_arriving_before_the_clusters_keys_has_them_fetched() -> Result<()> {
    let cluster = Cluster::new()?;
    let source = Arc::new(Published(cluster.keys.clone()));
    let tokens = ClusterTokens(PublishedKeys::on_request(source, ClusterTokenVerifier::new));

    let token = cluster.pod_token("agent-x", "uid-1")?;

    assert_eq!(tokens.verify(&token, &pod()).await, Ok(()));
    Ok(())
}

/// A cluster's signing key and the key set it publishes.
pub(crate) struct Cluster {
    signing: EncodingKey,
    keys: String,
}

impl Cluster {
    pub(crate) fn new() -> Result<Self> {
        let pkcs8 =
            EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &SystemRandom::new())?;
        let pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, pkcs8.as_ref())?;
        let (x, y) = pair.public_key().as_ref()[1..].split_at(32);
        let key = json!({
            "kty": "EC", "crv": "P-256", "alg": "ES256", "use": "sig", "kid": KEY_ID,
            "x": URL_SAFE_NO_PAD.encode(x), "y": URL_SAFE_NO_PAD.encode(y),
        });
        Ok(Self {
            signing: EncodingKey::from_ec_der(pkcs8.as_ref()),
            keys: json!({"keys": [key]}).to_string(),
        })
    }

    pub(crate) fn tokens(&self) -> Result<ClusterTokens> {
        let verifier = ClusterTokenVerifier::new(&self.keys)?;
        Ok(ClusterTokens(PublishedKeys::fixed(verifier)))
    }

    /// The token the cluster gives the agent's audience for a pod of this name and UID.
    pub(crate) fn pod_token(&self, name: &str, uid: &str) -> Result<String> {
        let claims = json!({
            "aud": [TOKEN_AUDIENCE],
            "exp": unix_seconds() + 600,
            "kubernetes.io": bound(name, uid),
        });
        self.token(KEY_ID, claims)
    }

    fn token(&self, key_id: &str, claims: Value) -> Result<String> {
        let mut header = Header::new(Algorithm::ES256);
        header.kid = Some(key_id.into());
        Ok(jsonwebtoken::encode(&header, &claims, &self.signing)?)
    }
}

fn bound(pod: &str, uid: &str) -> Value {
    json!({
        "namespace": NAMESPACE,
        "node": {"name": "node-a", "uid": "node-uid"},
        "pod": {"name": pod, "uid": uid},
        "serviceaccount": {"name": "default", "uid": "account-uid"},
    })
}

struct Published(String);

#[async_trait]
impl KeySource for Published {
    async fn fetch(&self) -> Result<String> {
        Ok(self.0.clone())
    }
}

/// Meets agents without a network: every agent shows the same token.
struct Shown {
    token: String,
    met: AtomicUsize,
}

impl Shown {
    fn new(token: String) -> Arc<Self> {
        Arc::new(Self {
            token,
            met: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl Introductions for Shown {
    async fn meet(&self, agent: &Agent) -> Result<Pinned> {
        self.met.fetch_add(1, Ordering::Relaxed);
        let presented = rcgen::generate_simple_self_signed([agent.node.clone()])?;
        Pinned::trusting(presented.cert.der(), &agent.node, "127.0.0.1:7200".parse()?)
    }

    async fn proof(&self, _: &Pinned) -> Result<String> {
        Ok(self.token.clone())
    }
}

fn identities(cluster: &Cluster, shown: Arc<Shown>) -> Result<AgentIdentities> {
    Ok(AgentIdentities::new(
        shown,
        cluster.tokens()?,
        NAMESPACE.into(),
    ))
}

fn agent() -> Agent {
    Agent {
        name: "agent-x".into(),
        uid: "uid-1".into(),
        address: "10.0.0.7".into(),
        node: "node-a".into(),
        leaving: false,
    }
}

fn pod() -> PodIdentity<'static> {
    PodIdentity {
        namespace: NAMESPACE,
        name: "agent-x",
        uid: "uid-1",
        node: "node-a",
    }
}

fn unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}
