use std::{collections::HashMap, sync::Mutex, time::Duration};

use anyhow::{Context, Result};
use async_trait::async_trait;

use crate::{
    actor::ActorKey,
    clock::{Clock, SystemClock},
    platform_events::sessions::SessionRevocation,
    postgres::PostgresDatabase,
};

use super::{
    ControlPlaneService,
    session::{INVOKE_KEY_SUBJECT, MAX_SESSION_LIFETIME_SECONDS, SessionRevoked},
};

const CLOCK_SKEW_MS: i64 = 250;
/// Every session a record refuses has expired by then, including the 5 s issue-time allowance.
const RECORD_LIFETIME_MS: i64 = (MAX_SESSION_LIFETIME_SECONDS + 5) * 1000;

impl ControlPlaneService {
    /// Refuses the subject's sessions on the actor, or every subject's, issued before the returned
    /// Unix milliseconds, and closes their sockets. Returns once later sessions are accepted.
    pub(super) async fn revoke_sessions(
        &self,
        actor: &ActorKey,
        subject: Option<&str>,
    ) -> Result<i64> {
        // Sessions carry whole-second issue times; the boundary follows every replica's clock.
        let revoked_before_ms = ((now_ms()? + CLOCK_SKEW_MS) / 1000 + 1) * 1000;
        self.session_revocations
            .revoke(actor, subject, revoked_before_ms)
            .await?;
        if let Some(gateway) = &self.gateway {
            gateway
                .connections
                .bus
                .revoke_sessions(actor, subject, revoked_before_ms)
                .await?;
        }
        self.session_events.record(SessionRevocation {
            actor: actor.clone(),
            subject: subject.map(str::to_owned),
            at_ms: SystemClock.now_ms()?,
        });
        let remaining = revoked_before_ms + CLOCK_SKEW_MS - now_ms()?;
        tokio::time::sleep(Duration::from_millis(remaining.max(0) as u64)).await;
        Ok(revoked_before_ms)
    }

    pub(super) async fn ensure_session_current(
        &self,
        actor: &ActorKey,
        subject: &str,
        issued_at: i64,
    ) -> Result<()> {
        if subject == INVOKE_KEY_SUBJECT {
            return Ok(());
        }
        match self
            .session_revocations
            .revoked_before_ms(actor, subject)
            .await?
        {
            Some(revoked_before_ms) if issued_at * 1000 < revoked_before_ms => {
                Err(SessionRevoked.into())
            }
            _ => Ok(()),
        }
    }
}

fn now_ms() -> Result<i64> {
    i64::try_from(SystemClock.now_ms()?).context("session revocation clock overflow")
}

/// Readers ignore expiry: an expired record only refuses sessions that have expired too.
#[async_trait]
pub(super) trait SessionRevocations: Send + Sync {
    /// Refuses sessions issued before `revoked_before_ms` for `subject`, or every subject, and
    /// drops expired records.
    async fn revoke(
        &self,
        actor: &ActorKey,
        subject: Option<&str>,
        revoked_before_ms: i64,
    ) -> Result<()>;
    /// The latest boundary for the subject on the actor, whole-actor revocations included.
    async fn revoked_before_ms(&self, actor: &ActorKey, subject: &str) -> Result<Option<i64>>;
}

pub(super) struct PostgresSessionRevocations {
    database: PostgresDatabase,
}

impl PostgresSessionRevocations {
    pub(super) fn new(database: PostgresDatabase) -> Self {
        Self { database }
    }
}

#[async_trait]
impl SessionRevocations for PostgresSessionRevocations {
    async fn revoke(
        &self,
        actor: &ActorKey,
        subject: Option<&str>,
        revoked_before_ms: i64,
    ) -> Result<()> {
        self.database
            .execute(
                "DELETE FROM durable_actors_session_revocation WHERE expires_at_ms < $1",
                &[&revoked_before_ms],
            )
            .await?;
        self.database
            .execute(
                "INSERT INTO durable_actors_session_revocation (
                    project_id, actor_name, actor_id, subject, revoked_before_ms, expires_at_ms
                 ) VALUES ($1, $2, $3, $4, $5, $6)
                 ON CONFLICT (project_id, actor_name, actor_id, subject) DO UPDATE SET
                    revoked_before_ms = EXCLUDED.revoked_before_ms,
                    expires_at_ms = EXCLUDED.expires_at_ms",
                &[
                    &actor.project_id,
                    &actor.actor_name,
                    &actor.actor_id,
                    &subject.unwrap_or_default(),
                    &revoked_before_ms,
                    &(revoked_before_ms + RECORD_LIFETIME_MS),
                ],
            )
            .await?;
        Ok(())
    }

    async fn revoked_before_ms(&self, actor: &ActorKey, subject: &str) -> Result<Option<i64>> {
        Ok(self
            .database
            .query_opt(
                "SELECT max(revoked_before_ms) AS revoked_before_ms
                 FROM durable_actors_session_revocation
                 WHERE project_id = $1 AND actor_name = $2 AND actor_id = $3
                   AND subject IN ($4, '')",
                &[
                    &actor.project_id,
                    &actor.actor_name,
                    &actor.actor_id,
                    &subject,
                ],
            )
            .await?
            .and_then(|row| row.get("revoked_before_ms")))
    }
}

/// For one process: records live a few minutes, so losing them on restart is acceptable.
#[derive(Default)]
pub(super) struct MemorySessionRevocations {
    records: Mutex<HashMap<(ActorKey, String), i64>>,
}

#[async_trait]
impl SessionRevocations for MemorySessionRevocations {
    async fn revoke(
        &self,
        actor: &ActorKey,
        subject: Option<&str>,
        revoked_before_ms: i64,
    ) -> Result<()> {
        let mut records = self.records.lock().unwrap();
        records.retain(|_, before_ms| *before_ms + RECORD_LIFETIME_MS >= revoked_before_ms);
        let subject = subject.unwrap_or_default().to_owned();
        records.insert((actor.clone(), subject), revoked_before_ms);
        Ok(())
    }

    async fn revoked_before_ms(&self, actor: &ActorKey, subject: &str) -> Result<Option<i64>> {
        let records = self.records.lock().unwrap();
        Ok([subject, ""]
            .into_iter()
            .filter_map(|subject| records.get(&(actor.clone(), subject.to_owned())))
            .copied()
            .max())
    }
}

#[cfg(test)]
#[path = "../../tests/unit/control_plane/session_revocations.rs"]
mod tests;
