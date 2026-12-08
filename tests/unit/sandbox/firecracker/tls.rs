use std::path::PathBuf;

use ::aws_lc_rs::{rand::SystemRandom, signature::Ed25519KeyPair};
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
        agent::{
            identity_routes,
            tickets::{self, Tickets},
        },
        agents::Agent,
        identity::{IDENTITY_PATH, Introductions, Pinned, TlsIntroductions},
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

/// An agent's identity route behind its tickets, served as the agent serves it.
async fn serve(issuer: &ActorJwtIssuer, token_file: PathBuf) -> Result<SocketAddr> {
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
    let listener = identity.listen(TcpListener::bind("127.0.0.1:0").await?)?;
    let address = listener.local_addr()?;
    let routes = identity_routes(token_file)
        .layer(middleware::from_fn_with_state(tickets, tickets::authorize))
        .into_make_service_with_connect_info::<Peer>();
    tokio::spawn(async move { axum::serve(listener, routes).await });
    Ok(address)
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
