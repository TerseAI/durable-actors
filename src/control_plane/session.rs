use std::{collections::HashMap, sync::Arc};

use anyhow::{Context, Result, ensure};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use serde::{Deserialize, Serialize};

use super::{
    admin::validate_component,
    auth::{bearer_token, decode_public_keys, unix_seconds},
};
use crate::actor::ActorKey;
use serde_json::Value;

pub(super) const MAX_SESSION_LIFETIME_SECONDS: i64 = 300;
pub(super) const INVOKE_KEY_SUBJECT: &str = "invoke-api-key";
// Sessions are JWTs capped at 8 KiB.
const MAX_SESSION_METADATA_BYTES: usize = 2048;

#[derive(Clone)]
pub(crate) struct SessionVerifier {
    keys: Arc<HashMap<String, DecodingKey>>,
    validation: Validation,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ActorSession {
    pub iss: String,
    pub aud: String,
    #[serde(rename = "sub")]
    pub subject: String,
    pub jti: String,
    #[serde(rename = "projectId")]
    pub project_id: String,
    pub scope: String,
    pub iat: i64,
    pub nbf: i64,
    #[serde(rename = "exp")]
    pub expires_at: i64,
    #[serde(rename = "actorName", default, skip_serializing_if = "Option::is_none")]
    pub actor_name: Option<String>,
    #[serde(rename = "actorId", default, skip_serializing_if = "Option::is_none")]
    pub actor_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
}

/// A revocation covers the session: it was issued before its subject's access to the actor was revoked.
#[derive(Debug)]
pub(crate) struct SessionRevoked;

impl std::fmt::Display for SessionRevoked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("actor session was revoked")
    }
}

impl std::error::Error for SessionRevoked {}

/// Narrows a session to one actor, and names who it is for.
#[derive(Clone, Debug, Default)]
pub(crate) struct SessionScope {
    pub actor_name: Option<String>,
    pub actor_id: Option<String>,
    pub metadata: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct InvocationGrant {
    pub subject: String,
    pub grant_id: String,
    pub expires_at: i64,
    pub methods: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
}

impl InvocationGrant {
    /// The session's subject and metadata, for the actor method it calls. Invoke-key calls have none.
    pub(crate) fn caller(&self) -> Option<crate::actor::InvocationCaller> {
        (self.subject != INVOKE_KEY_SUBJECT).then(|| crate::actor::InvocationCaller {
            subject: self.subject.clone(),
            metadata: self.metadata.clone().unwrap_or(Value::Null),
        })
    }
}

impl SessionVerifier {
    pub(super) fn new(keys: &str, issuer: &str, audience: &str) -> Result<Self> {
        let mut validation = Validation::new(Algorithm::EdDSA);
        validation.set_issuer(&[issuer]);
        validation.set_audience(&[audience]);
        validation.set_required_spec_claims(&["iss", "aud", "sub", "exp", "nbf"]);
        validation.validate_nbf = true;
        validation.leeway = 0;
        Ok(Self {
            keys: Arc::new(decode_public_keys(keys)?),
            validation,
        })
    }

    pub(crate) fn authenticate(
        &self,
        authorization: &str,
        project_id: &str,
    ) -> Result<ActorSession> {
        self.verify(bearer_token(authorization)?, project_id)
    }

    /// Admits a socket, or renews one, for an actor this session covers.
    pub(crate) fn admit_socket(&self, token: &str, actor: &ActorKey) -> Result<ActorSession> {
        let session = self.verify(token, &actor.project_id)?;
        ensure!(
            session.admits(actor),
            "actor session does not cover this actor"
        );
        Ok(session)
    }

    fn verify(&self, token: &str, project_id: &str) -> Result<ActorSession> {
        ensure!(token.len() <= 8192, "actor session is too large");
        let header = decode_header(token)?;
        ensure!(
            header.typ.as_deref() == Some("JWT"),
            "invalid actor session type"
        );
        let key = self
            .keys
            .get(
                header
                    .kid
                    .as_deref()
                    .context("actor session key ID is required")?,
            )
            .context("unknown actor session key")?;
        let session = decode::<ActorSession>(token, key, &self.validation)?.claims;
        session.validate(unix_seconds()?)?;
        ensure!(
            session.project_id == project_id,
            "actor session project mismatch"
        );
        Ok(session)
    }
}

impl ActorSession {
    pub(super) fn validate(&self, now: i64) -> Result<()> {
        ensure!(
            self.scope == "actor:session",
            "actor session purpose mismatch"
        );
        validate_component("project ID", &self.project_id, 64)?;
        ensure!(
            !self.subject.is_empty()
                && self.subject.len() <= 128
                && !self.jti.is_empty()
                && self.jti.len() <= 128,
            "invalid actor session identity"
        );
        ensure!(
            self.iat <= now + 5
                && self.expires_at > now
                && self.expires_at > self.iat
                && self.expires_at.saturating_sub(self.iat) <= MAX_SESSION_LIFETIME_SECONDS,
            "invalid actor session lifetime"
        );
        self.validate_scope()
    }

    pub(crate) fn invocation(
        self,
        actor: &ActorKey,
        published_methods: Vec<String>,
    ) -> Result<InvocationGrant> {
        ensure!(
            self.project_id == actor.project_id,
            "actor session project mismatch"
        );
        ensure!(
            self.admits(actor),
            "actor session does not cover this actor"
        );
        ensure!(
            !published_methods.is_empty(),
            "actor has no published RPC methods"
        );
        Ok(InvocationGrant {
            subject: self.subject,
            grant_id: self.jti,
            expires_at: self.expires_at,
            methods: published_methods,
            metadata: self.metadata,
        })
    }
}

impl ActorSession {
    fn validate_scope(&self) -> Result<()> {
        if let Some(name) = &self.actor_name {
            validate_component("actor name", name, 128)?;
        }
        if let Some(id) = &self.actor_id {
            ensure!(
                self.actor_name.is_some(),
                "an actor ID scope needs an actor name"
            );
            validate_component("actor ID", id, 255)?;
        }
        if let Some(metadata) = &self.metadata {
            ensure!(
                metadata.to_string().len() <= MAX_SESSION_METADATA_BYTES,
                "session metadata exceeds {MAX_SESSION_METADATA_BYTES} bytes"
            );
        }
        Ok(())
    }

    fn admits(&self, actor: &ActorKey) -> bool {
        self.actor_name
            .as_ref()
            .is_none_or(|name| *name == actor.actor_name)
            && self
                .actor_id
                .as_ref()
                .is_none_or(|id| *id == actor.actor_id)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/control_plane/session.rs"]
mod tests;
