use std::{
    path::PathBuf,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use ::aws_lc_rs::{rand::SystemRandom, signature::Ed25519KeyPair};
use async_trait::async_trait;
use axum::middleware;
use base64::{Engine, engine::general_purpose::STANDARD};

use super::*;
use crate::{
    control_plane::{
        ActorJwtIssuer,
        agent_ticket::{self, AgentTicketVerifier},
        published_keys::PublishedKeys,
    },
    sandbox::firecracker::{
        FirecrackerConfig, Fleet,
        agent::{
            identity_routes,
            tickets::{self, Tickets},
        },
        agents::{Agent, AgentListing},
        identity::{
            AgentIdentities, IDENTITY_PATH, IdentityProof, Introductions, Pinned, TlsIntroductions,
            tests::{Cluster, NAMESPACE},
        },
    },
};

const NODE: &str = "node-a";

#[tokio::test]
async fn an_agent_shows_its_token_over_a_connection_that_accepts_only_its_certificate() -> Result<()>
{
    let issuer = issuer()?;
    let token = tempfile::NamedTempFile::new()?;
    std::fs::write(token.path(), "the-pods-token\n")?;
    let address = serve(&issuer, token.path().into()).await?;
    let introductions = TlsIntroductions::new(address.port(), issuer);

    let pinned = introductions.meet(&agent()).await?;

    assert_eq!(introductions.proof(&pinned).await?, "the-pods-token");
    Ok(())
}

#[tokio::test]
async fn a_connection_that_accepts_another_certificate_refuses_the_agent() -> Result<()> {
    let issuer = issuer()?;
    let address = serve(&issuer, PathBuf::new()).await?;
    let another = rcgen::generate_simple_self_signed([NODE.to_owned()])?;
    let pinned = Pinned::trusting(another.cert.der(), NODE, address)?;

    let refused = pinned
        .request(&issuer, reqwest::Method::GET, IDENTITY_PATH, Vec::new())?
        .send()
        .await
        .unwrap_err();

    assert!(refused.is_connect());
    Ok(())
}

#[tokio::test]
async fn a_request_reaches_the_agent_that_replaced_the_one_last_met() -> Result<()> {
    let (issuer, cluster) = (issuer()?, Cluster::new()?);
    let first = AgentPod::start(&issuer, &cluster, "uid-1", "127.0.0.1:0").await?;
    let agent = first.address.to_string();
    let pods = Listed::new("uid-1");
    let fleet = fleet(&cluster, pods.clone(), &issuer, first.address.port())?;
    assert_eq!(shown(&fleet, &agent).await?, first.token);

    first.stop().await?;
    let second = AgentPod::start(&issuer, &cluster, "uid-2", &agent).await?;
    pods.replace("uid-2");

    assert_eq!(shown(&fleet, &agent).await?, second.token);
    assert_eq!(shown(&fleet, &agent).await?, second.token);
    assert_eq!(pods.listings.load(Ordering::Relaxed), 2);
    Ok(())
}

#[tokio::test]
async fn an_agent_that_shows_another_pods_token_gets_no_request_until_its_pod_is_listed()
-> Result<()> {
    let (issuer, cluster) = (issuer()?, Cluster::new()?);
    let served = AgentPod::start(&issuer, &cluster, "uid-2", "127.0.0.1:0").await?;
    let agent = served.address.to_string();
    let pods = Listed::new("uid-1");
    let fleet = fleet(&cluster, pods.clone(), &issuer, served.address.port())?;

    let refused = shown(&fleet, &agent).await.unwrap_err();
    assert!(format!("{refused:#}").contains("it is another pod's"));
    assert_eq!(pods.listings.load(Ordering::Relaxed), 1);

    tokio::time::sleep(LISTING_AGE).await;
    pods.replace("uid-2");

    assert_eq!(shown(&fleet, &agent).await?, served.token);
    assert_eq!(pods.listings.load(Ordering::Relaxed), 2);
    Ok(())
}

/// A listing this old is taken again for an agent that is not the one listed.
const LISTING_AGE: Duration = Duration::from_millis(1100);

/// The token the agent at `agent` shows, asked for as the fleet asks an agent anything.
async fn shown(fleet: &Fleet, agent: &str) -> Result<String> {
    let response = fleet
        .call(agent, reqwest::Method::GET, IDENTITY_PATH, Vec::new())
        .await?;
    let proof: IdentityProof = response.error_for_status()?.json().await?;
    Ok(proof.token)
}

fn fleet(
    cluster: &Cluster,
    pods: Arc<Listed>,
    issuer: &ActorJwtIssuer,
    port: u16,
) -> Result<Fleet> {
    let identities = AgentIdentities::new(
        Arc::new(TlsIntroductions::new(port, issuer.clone())),
        cluster.tokens()?,
        NAMESPACE.into(),
    );
    let config = FirecrackerConfig {
        namespace: NAMESPACE.into(),
        agent_selector: String::new(),
        agent_port: port,
        capacity: None,
    };
    Ok(Fleet::of(pods, identities, config, issuer.clone()))
}

/// The one agent pod Kubernetes lists at the test's address.
struct Listed {
    uid: Mutex<&'static str>,
    listings: AtomicUsize,
}

impl Listed {
    fn new(uid: &'static str) -> Arc<Self> {
        Arc::new(Self {
            uid: Mutex::new(uid),
            listings: AtomicUsize::new(0),
        })
    }

    fn replace(&self, uid: &'static str) {
        *self.uid.lock().unwrap() = uid;
    }
}

#[async_trait]
impl AgentListing for Listed {
    async fn running(&self) -> Result<Vec<Agent>> {
        self.listings.fetch_add(1, Ordering::Relaxed);
        Ok(vec![Agent {
            uid: (*self.uid.lock().unwrap()).into(),
            ..agent()
        }])
    }
}

/// An agent serving its pod's token until it is stopped, as a pod that is deleted is.
struct AgentPod {
    address: SocketAddr,
    token: String,
    stop: tokio::sync::oneshot::Sender<()>,
    served: tokio::task::JoinHandle<std::io::Result<()>>,
    _token_file: tempfile::NamedTempFile,
}

impl AgentPod {
    async fn start(
        issuer: &ActorJwtIssuer,
        cluster: &Cluster,
        uid: &str,
        address: &str,
    ) -> Result<Self> {
        let token = cluster.pod_token("agent-x", uid)?;
        let token_file = tempfile::NamedTempFile::new()?;
        std::fs::write(token_file.path(), &token)?;
        let listener = TcpListener::bind(address).await?;
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let (address, served) = serve_on(listener, issuer, token_file.path().into(), async {
            let _ = stopped.await;
        })?;
        Ok(Self {
            address,
            token,
            stop,
            served,
            _token_file: token_file,
        })
    }

    /// Stops the agent and waits long enough for its port to be free and its listing old.
    async fn stop(self) -> Result<()> {
        let _ = self.stop.send(());
        self.served.await??;
        tokio::time::sleep(LISTING_AGE).await;
        Ok(())
    }
}

/// An agent's identity route behind its tickets, served as the agent serves it.
async fn serve(issuer: &ActorJwtIssuer, token_file: PathBuf) -> Result<SocketAddr> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    Ok(serve_on(listener, issuer, token_file, std::future::pending())?.0)
}

fn serve_on(
    listener: TcpListener,
    issuer: &ActorJwtIssuer,
    token_file: PathBuf,
    stopped: impl Future<Output = ()> + Send + 'static,
) -> Result<(SocketAddr, tokio::task::JoinHandle<std::io::Result<()>>)> {
    let identity = ServerIdentity::generate(NODE)?;
    let verifier = AgentTicketVerifier::new(
        &issuer.verifier_keys_json()?,
        "issuer",
        &agent_ticket::audience("authority"),
    )?;
    let tickets = Arc::new(Tickets::new(
        PublishedKeys::fixed(verifier),
        NODE.into(),
        identity.certificate.clone(),
    ));
    let listener = identity.listen(listener)?;
    let address = listener.local_addr()?;
    let routes = identity_routes(token_file)
        .layer(middleware::from_fn_with_state(tickets, tickets::authorize))
        .into_make_service_with_connect_info::<Peer>();
    let served = tokio::spawn(async move {
        axum::serve(listener, routes)
            .with_graceful_shutdown(stopped)
            .await
    });
    Ok((address, served))
}

fn agent() -> Agent {
    Agent {
        name: "agent-x".into(),
        uid: "uid-1".into(),
        address: "127.0.0.1".into(),
        node: NODE.into(),
        leaving: false,
    }
}

fn issuer() -> Result<ActorJwtIssuer> {
    let key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())?;
    ActorJwtIssuer::from_base64_pkcs8(
        &STANDARD.encode(key.as_ref()),
        "key",
        "issuer",
        "authority",
        "invocation",
        Duration::from_secs(1800),
    )
}
