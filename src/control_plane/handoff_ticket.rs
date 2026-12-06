use anyhow::{Context, Result, ensure};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header, jwk::JwkSet};
use serde::{Deserialize, Serialize};

pub(crate) const HANDOFF_SCOPE: &str = "node-cache:handoff";

/// Lets node caches move parked databases between nodes. Only the pool manager issues it, so a
/// host token, which any sandbox holds, can never start a move.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct HandoffTicket {
    pub iss: String,
    pub aud: String,
    pub scope: String,
    pub iat: i64,
    pub nbf: i64,
    pub exp: i64,
}

pub(crate) fn handoff_audience(authority_audience: &str) -> String {
    format!("{authority_audience}:node-cache-handoff")
}

pub(crate) struct HandoffTicketVerifier {
    keys: JwkSet,
    issuer: String,
    audience: String,
}

impl HandoffTicketVerifier {
    pub(crate) fn new(keys: JwkSet, issuer: String, authority_audience: &str) -> Self {
        Self {
            keys,
            issuer,
            audience: handoff_audience(authority_audience),
        }
    }

    pub(crate) fn verify(&self, authorization: &str) -> Result<()> {
        let token = authorization
            .strip_prefix("Bearer ")
            .context("handoff ticket must be a bearer token")?;
        ensure!(token.len() <= 8 * 1024, "handoff ticket is too large");
        let header = decode_header(token)?;
        ensure!(
            header.alg == Algorithm::EdDSA,
            "invalid handoff ticket algorithm"
        );
        let key = self
            .keys
            .find(
                header
                    .kid
                    .as_deref()
                    .context("handoff signing key missing")?,
            )
            .context("unknown handoff signing key")?;
        let mut validation = Validation::new(Algorithm::EdDSA);
        validation.set_issuer(&[&self.issuer]);
        validation.set_audience(&[&self.audience]);
        let ticket = decode::<HandoffTicket>(token, &DecodingKey::from_jwk(key)?, &validation)?;
        ensure!(
            ticket.claims.scope == HANDOFF_SCOPE,
            "invalid handoff ticket scope"
        );
        Ok(())
    }
}
