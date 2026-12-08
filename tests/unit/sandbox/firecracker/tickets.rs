use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use anyhow::Result;
use async_trait::async_trait;
use aws_lc_rs::{rand::SystemRandom, signature::Ed25519KeyPair};
use base64::{Engine, engine::general_purpose::STANDARD};

use super::*;
use crate::{
    actor::ActorKey,
    control_plane::{
        ActorJwtIssuer,
        agent_ticket::{self, AgentRequest},
        published_keys::KeySource,
    },
    host::HostId,
};

const NODE: &str = "node-a";
const CERTIFICATE: &str = "sha256-of-the-agents-certificate";
const BODY: &str = r#"{"name":"do-actor-1"}"#;

#[tokio::test]
async fn a_ticket_admits_the_request_it_was_signed_for() -> Result<()> {
    let issuer = issuer("key", "authority")?;
    let admitted = tickets(&issuer)?
        .admit(create(&issuer.issue_agent_ticket(&creation())?, BODY)?)
        .await
        .unwrap();
    assert_eq!(to_bytes(admitted.into_body(), MAX_BODY_BYTES).await?, BODY);
    Ok(())
}

#[tokio::test]
async fn a_ticket_expires_in_a_minute() -> Result<()> {
    let issuer = issuer("key", "authority")?;
    let tickets = tickets(&issuer)?;
    let ticket = issuer.issue_agent_ticket(&creation())?;
    let now = unix_seconds();
    assert!(
        tickets
            .admit_at(create(&ticket, BODY)?, now + 50)
            .await
            .is_ok()
    );
    assert_eq!(
        refusal(tickets.admit_at(create(&ticket, BODY)?, now + 61).await),
        Refusal::Ticket(Refused::Expired)
    );
    Ok(())
}

#[tokio::test]
async fn a_ticket_for_another_node_is_refused() -> Result<()> {
    let issuer = issuer("key", "authority")?;
    let ticket = issuer.issue_agent_ticket(&AgentRequest {
        node: "node-b",
        ..creation()
    })?;
    assert_eq!(
        refusal(tickets(&issuer)?.admit(create(&ticket, BODY)?).await),
        Refusal::Ticket(Refused::Node)
    );
    Ok(())
}

#[tokio::test]
async fn a_ticket_for_another_certificate_is_refused() -> Result<()> {
    let issuer = issuer("key", "authority")?;
    let ticket = issuer.issue_agent_ticket(&AgentRequest {
        certificate: "sha256-of-another-certificate",
        ..creation()
    })?;
    assert_eq!(
        refusal(tickets(&issuer)?.admit(create(&ticket, BODY)?).await),
        Refusal::Ticket(Refused::Certificate)
    );
    Ok(())
}

#[tokio::test]
async fn a_ticket_for_another_audience_is_refused() -> Result<()> {
    let key = key()?;
    let issuer = signing(&key, "key", "authority")?;
    let elsewhere = signing(&key, "key", "another-authority")?;
    let ticket = elsewhere.issue_agent_ticket(&creation())?;
    assert_eq!(
        refusal(tickets(&issuer)?.admit(create(&ticket, BODY)?).await),
        Refusal::Ticket(Refused::Audience)
    );
    Ok(())
}

#[tokio::test]
async fn a_host_token_is_no_ticket() -> Result<()> {
    let issuer = issuer("key", "authority")?;
    let host = issuer.issue_host(
        "org-test",
        &HostId::new("host.v3.r1.one"),
        &uuid::Uuid::new_v4().to_string(),
        "r1",
        "us-west",
        &ActorKey {
            project_id: "default".into(),
            actor_name: "Counter".into(),
            actor_id: "one".into(),
        },
    )?;
    assert_eq!(
        refusal(tickets(&issuer)?.admit(create(&host.token, BODY)?).await),
        Refusal::Ticket(Refused::Malformed)
    );
    Ok(())
}

#[tokio::test]
async fn a_ticket_for_another_method_or_path_is_refused() -> Result<()> {
    let issuer = issuer("key", "authority")?;
    let deletion = AgentRequest {
        method: "DELETE",
        ..creation()
    };
    let drain = AgentRequest {
        path: "/drain",
        ..creation()
    };
    for signed in [deletion, drain] {
        let ticket = issuer.issue_agent_ticket(&signed)?;
        assert_eq!(
            refusal(tickets(&issuer)?.admit(create(&ticket, BODY)?).await),
            Refusal::Ticket(Refused::Request)
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_ticket_admits_no_other_body() -> Result<()> {
    let issuer = issuer("key", "authority")?;
    let tickets = tickets(&issuer)?;
    let ticket = issuer.issue_agent_ticket(&creation())?;
    let altered = BODY.replace("do-actor-1", "do-actor-2");
    assert_eq!(
        refusal(tickets.admit(create(&ticket, &altered)?).await),
        Refusal::Ticket(Refused::Body)
    );
    let large = "a".repeat(MAX_BODY_BYTES + 1);
    assert_eq!(
        refusal(tickets.admit(create(&ticket, &large)?).await),
        Refusal::BodyTooLarge
    );
    Ok(())
}

#[tokio::test]
async fn a_request_without_a_ticket_is_refused() -> Result<()> {
    let tickets = tickets(&issuer("key", "authority")?)?;
    let bare = Request::post("/vms").body(Body::from(BODY))?;
    assert_eq!(refusal(tickets.admit(bare).await), Refusal::NoTicket);
    assert_eq!(
        refusal(tickets.admit(create("a-shared-token", BODY)?).await),
        Refusal::Ticket(Refused::Malformed)
    );
    Ok(())
}

#[tokio::test]
async fn a_ticket_signed_with_an_unknown_key_brings_one_early_fetch() -> Result<()> {
    let (old, new, unknown) = (
        issuer("old", "authority")?,
        issuer("new", "authority")?,
        issuer("unknown", "authority")?,
    );
    let source = Arc::new(Published {
        keys: new.verifier_keys_json()?,
        fetches: AtomicUsize::new(0),
    });
    let keys = PublishedKeys::on_request(source.clone(), verifier);
    keys.set(verifier(&old.verifier_keys_json()?)?);
    let tickets = Tickets::new(keys, NODE.into(), CERTIFICATE.into());

    let rotated = new.issue_agent_ticket(&creation())?;
    assert!(tickets.admit(create(&rotated, BODY)?).await.is_ok());
    assert_eq!(source.fetches.load(Ordering::Relaxed), 1);

    let stray = unknown.issue_agent_ticket(&creation())?;
    assert_eq!(
        refusal(tickets.admit(create(&stray, BODY)?).await),
        Refusal::Ticket(Refused::UnknownKey)
    );
    assert_eq!(source.fetches.load(Ordering::Relaxed), 1);
    Ok(())
}

#[tokio::test]
async fn an_agent_without_keys_is_unavailable() -> Result<()> {
    let issuer = issuer("key", "authority")?;
    let tickets = Tickets::new(PublishedKeys::unloaded(), NODE.into(), CERTIFICATE.into());
    let ticket = issuer.issue_agent_ticket(&creation())?;
    let refusal = refusal(tickets.admit(create(&ticket, BODY)?).await);
    assert_eq!(refusal, Refusal::NoKeys);
    assert_eq!(refusal.status(), StatusCode::SERVICE_UNAVAILABLE);
    Ok(())
}

struct Published {
    keys: String,
    fetches: AtomicUsize,
}

#[async_trait]
impl KeySource for Published {
    async fn fetch(&self) -> Result<String> {
        self.fetches.fetch_add(1, Ordering::Relaxed);
        Ok(self.keys.clone())
    }
}

fn issuer(key_id: &str, authority_audience: &str) -> Result<ActorJwtIssuer> {
    signing(&key()?, key_id, authority_audience)
}

fn key() -> Result<String> {
    let key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())?;
    Ok(STANDARD.encode(key.as_ref()))
}

fn signing(key: &str, key_id: &str, authority_audience: &str) -> Result<ActorJwtIssuer> {
    ActorJwtIssuer::from_base64_pkcs8(
        key,
        key_id,
        "issuer",
        authority_audience,
        "invocation",
        Duration::from_secs(1800),
    )
}

fn tickets(issuer: &ActorJwtIssuer) -> Result<Tickets> {
    let verifier = verifier(&issuer.verifier_keys_json()?)?;
    Ok(Tickets::new(
        PublishedKeys::fixed(verifier),
        NODE.into(),
        CERTIFICATE.into(),
    ))
}

fn verifier(keys: &str) -> Result<AgentTicketVerifier> {
    AgentTicketVerifier::new(keys, "issuer", &agent_ticket::audience("authority"))
}

fn creation() -> AgentRequest<'static> {
    AgentRequest {
        node: NODE,
        certificate: CERTIFICATE,
        method: "POST",
        path: "/vms",
        body: BODY.as_bytes(),
    }
}

fn create(token: &str, body: &str) -> Result<Request> {
    Ok(Request::post("/vms")
        .header(AUTHORIZATION, format!("Bearer {token}"))
        .body(Body::from(body.to_owned()))?)
}

fn refusal(admitted: Result<Request, Refusal>) -> Refusal {
    admitted.expect_err("the request is refused")
}
