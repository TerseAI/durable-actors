//! The ticket a Firecracker node's agent takes for one request. The control plane signs it for one
//! node and the certificate its agent serves with, one method and path and one body, and it
//! expires in a minute.

use std::collections::HashMap;

use anyhow::Result;
use aws_lc_rs::digest::{SHA256, digest};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header, errors::ErrorKind};
use serde::{Deserialize, Serialize};

const SCOPE: &str = "firecracker:agent";
const LIFETIME_SECONDS: i64 = 60;
const CLOCK_SKEW_SECONDS: i64 = 5;

/// The audience of agent tickets under a control plane's authority audience.
pub(crate) fn audience(authority_audience: &str) -> String {
    format!("{authority_audience}:firecracker-agent")
}

/// A request to the agent on `node` that serves with the certificate of this SHA-256.
pub(crate) struct AgentRequest<'a> {
    pub node: &'a str,
    pub certificate: &'a str,
    pub method: &'a str,
    pub path: &'a str,
    pub body: &'a [u8],
}

/// The agent a ticket names: its node, and the SHA-256 of the certificate it serves with.
pub(crate) struct AgentAddress<'a> {
    pub node: &'a str,
    pub certificate: &'a str,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct AgentTicket {
    iss: String,
    aud: String,
    scope: String,
    iat: i64,
    nbf: i64,
    exp: i64,
    node: String,
    certificate_sha256: String,
    method: String,
    path: String,
    body_sha256: String,
}

impl AgentTicket {
    pub(super) fn issued(
        request: &AgentRequest<'_>,
        iss: String,
        aud: String,
        now: i64,
        lifetime: i64,
    ) -> Self {
        Self {
            iss,
            aud,
            scope: SCOPE.into(),
            iat: now,
            nbf: now,
            exp: now + lifetime.min(LIFETIME_SECONDS),
            node: request.node.into(),
            certificate_sha256: request.certificate.into(),
            method: request.method.into(),
            path: request.path.into(),
            body_sha256: sha256(request.body),
        }
    }

    /// Whether the ticket is for this method and path on this node's agent. A ticket signed for
    /// another certificate was meant for whoever presented that one, so it is worth nothing here.
    pub(crate) fn addressed(
        &self,
        agent: &AgentAddress<'_>,
        method: &str,
        path: &str,
    ) -> Result<(), Refused> {
        if self.node != agent.node {
            return Err(Refused::Node);
        }
        if self.certificate_sha256 != agent.certificate {
            return Err(Refused::Certificate);
        }
        if self.method != method || self.path != path {
            return Err(Refused::Request);
        }
        Ok(())
    }

    pub(crate) fn covers(&self, body: &[u8]) -> Result<(), Refused> {
        match self.body_sha256 == sha256(body) {
            true => Ok(()),
            false => Err(Refused::Body),
        }
    }

    fn in_force(&self, now: i64) -> Result<(), Refused> {
        if self.scope != SCOPE {
            return Err(Refused::Scope);
        }
        if self.iat.max(self.nbf) > now + CLOCK_SKEW_SECONDS {
            return Err(Refused::NotActive);
        }
        if now >= self.exp {
            return Err(Refused::Expired);
        }
        if self.exp - self.iat > LIFETIME_SECONDS {
            return Err(Refused::Lifetime);
        }
        Ok(())
    }
}

pub(crate) fn sha256(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(digest(&SHA256, bytes))
}

/// Why a ticket is refused. Agents log it, so it holds nothing of the ticket.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    Malformed,
    UnknownKey,
    Signature,
    Issuer,
    Audience,
    Scope,
    NotActive,
    Expired,
    Lifetime,
    Node,
    Certificate,
    Request,
    Body,
}

impl Refused {
    pub(crate) fn reason(self) -> &'static str {
        match self {
            Self::Malformed => "malformed",
            Self::UnknownKey => "unknown_key",
            Self::Signature => "signature",
            Self::Issuer => "issuer",
            Self::Audience => "audience",
            Self::Scope => "scope",
            Self::NotActive => "not_active",
            Self::Expired => "expired",
            Self::Lifetime => "lifetime",
            Self::Node => "node",
            Self::Certificate => "certificate",
            Self::Request => "request",
            Self::Body => "body",
        }
    }
}

pub(crate) struct AgentTicketVerifier {
    keys: HashMap<String, DecodingKey>,
    validation: Validation,
}

impl AgentTicketVerifier {
    pub(crate) fn new(public_keys_json: &str, issuer: &str, audience: &str) -> Result<Self> {
        let mut validation = Validation::new(Algorithm::EdDSA);
        validation.set_issuer(&[issuer]);
        validation.set_audience(&[audience]);
        // The ticket's own times are checked against the caller's clock.
        validation.validate_exp = false;
        Ok(Self {
            keys: super::auth::decode_public_keys(public_keys_json)?,
            validation,
        })
    }

    /// The ticket in `token`, if the control plane signed it and it is in force at `now`.
    pub(crate) fn verify_at(&self, token: &str, now: i64) -> Result<AgentTicket, Refused> {
        let header = decode_header(token).map_err(|_| Refused::Malformed)?;
        let key_id = header.kid.ok_or(Refused::Malformed)?;
        let key = self.keys.get(&key_id).ok_or(Refused::UnknownKey)?;
        let ticket = decode::<AgentTicket>(token, key, &self.validation)
            .map_err(|error| refused(error.kind()))?
            .claims;
        ticket.in_force(now)?;
        Ok(ticket)
    }
}

fn refused(error: &ErrorKind) -> Refused {
    match error {
        ErrorKind::InvalidSignature => Refused::Signature,
        ErrorKind::InvalidIssuer => Refused::Issuer,
        ErrorKind::InvalidAudience => Refused::Audience,
        _ => Refused::Malformed,
    }
}
