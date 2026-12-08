//! Admits a request only with the control plane's ticket for it: signed for this node and the
//! certificate the agent serves with, the request's method and path, and its body.

use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use axum::{
    body::{Body, to_bytes},
    extract::{ConnectInfo, Request, State},
    http::{StatusCode, header::AUTHORIZATION, request::Parts},
    middleware::Next,
    response::{IntoResponse, Response},
};

use super::tls::Peer;
use crate::control_plane::{
    agent_ticket::{AgentAddress, AgentTicket, AgentTicketVerifier, Refused},
    published_keys::PublishedKeys,
};

/// A body is read whole to be checked against its ticket. The largest, a VM's creation, holds a
/// reference to the code and the project's secrets, themselves 64 KiB at most.
const MAX_BODY_BYTES: usize = 1024 * 1024;

pub(super) type TicketKeys = PublishedKeys<AgentTicketVerifier>;

pub(super) struct Tickets {
    keys: Arc<TicketKeys>,
    node: String,
    /// The SHA-256 of the certificate the agent serves with.
    certificate: String,
}

pub(super) async fn authorize(
    State(tickets): State<Arc<Tickets>>,
    request: Request,
    next: Next,
) -> Response {
    let (method, path) = (request.method().clone(), request.uri().path().to_owned());
    let peer = request
        .extensions()
        .get::<ConnectInfo<Peer>>()
        .map(|ConnectInfo(Peer(peer))| tracing::field::display(peer.ip()));
    match tickets.admit(request).await {
        Ok(request) => next.run(request).await,
        Err(refusal) => {
            tracing::warn!(event = "firecracker_agent_request_refused", reason = refusal.reason(),
                %method, path, peer, "Firecracker agent refused a request");
            (refusal.status(), refusal.reason()).into_response()
        }
    }
}

impl Tickets {
    pub fn new(keys: Arc<TicketKeys>, node: String, certificate: String) -> Self {
        Self {
            keys,
            node,
            certificate,
        }
    }

    async fn admit(&self, request: Request) -> Result<Request, Refusal> {
        self.admit_at(request, unix_seconds()).await
    }

    /// The request with its body read, if a ticket in force at `now` was signed for it.
    async fn admit_at(&self, request: Request, now: i64) -> Result<Request, Refusal> {
        let (parts, body) = request.into_parts();
        let ticket = self.ticket(&parts, now).await?;
        let agent = AgentAddress {
            node: &self.node,
            certificate: &self.certificate,
        };
        ticket.addressed(&agent, parts.method.as_str(), parts.uri.path())?;
        let body = to_bytes(body, MAX_BODY_BYTES)
            .await
            .map_err(|_| Refusal::BodyTooLarge)?;
        ticket.covers(&body)?;
        Ok(Request::from_parts(parts, Body::from(body)))
    }

    /// A ticket signed with a key the agent lacks has the keys fetched before it is refused, so a
    /// control plane's new key needs no agent restart.
    async fn ticket(&self, parts: &Parts, now: i64) -> Result<AgentTicket, Refusal> {
        let token = bearer(parts).ok_or(Refusal::NoTicket)?;
        let verified = self.verify(token, now)?;
        if !matches!(verified, Err(Refused::UnknownKey)) {
            return Ok(verified?);
        }
        self.keys.refresh_early().await;
        Ok(self.verify(token, now)??)
    }

    fn verify(&self, token: &str, now: i64) -> Result<Result<AgentTicket, Refused>, Refusal> {
        self.keys
            .with(|verifier| verifier.verify_at(token, now))
            .ok_or(Refusal::NoKeys)
    }
}

fn bearer(parts: &Parts) -> Option<&str> {
    parts
        .headers
        .get(AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")
}

fn unix_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs() as i64)
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Refusal {
    /// The control plane's keys are not fetched yet, so no ticket can be checked.
    NoKeys,
    NoTicket,
    Ticket(Refused),
    BodyTooLarge,
}

impl From<Refused> for Refusal {
    fn from(refused: Refused) -> Self {
        Self::Ticket(refused)
    }
}

impl Refusal {
    fn reason(&self) -> &'static str {
        match self {
            Self::NoKeys => "keys_not_loaded",
            Self::NoTicket => "no_ticket",
            Self::Ticket(refused) => refused.reason(),
            Self::BodyTooLarge => "body_too_large",
        }
    }

    fn status(&self) -> StatusCode {
        match self {
            Self::NoKeys => StatusCode::SERVICE_UNAVAILABLE,
            Self::NoTicket | Self::Ticket(_) => StatusCode::UNAUTHORIZED,
            Self::BodyTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
        }
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/tickets.rs"]
mod tests;
