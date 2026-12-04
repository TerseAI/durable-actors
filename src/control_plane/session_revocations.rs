use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result};
use async_trait::async_trait;
use rusqlite::{Connection, params};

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

/// The most two replicas' clocks may disagree.
const CLOCK_SKEW_MS: i64 = 250;
/// Every session issued before a revocation has expired by then: the longest session plus the
/// allowance for issue times ahead of the verifier's clock.
const RECORD_LIFETIME_MS: i64 = (MAX_SESSION_LIFETIME_SECONDS + 5) * 1000;

impl ControlPlaneService {
    /// Refuses the subject's sessions on the actor, or every subject's, issued before the returned
    /// boundary in Unix milliseconds, and closes their sockets. Returns once sessions issued
    /// afterwards are accepted.
    pub(super) async fn revoke_sessions(
        &self,
        actor: &ActorKey,
        subject: Option<&str>,
    ) -> Result<i64> {
        let revoked_before_s = revocation_boundary(now_ms()?);
        self.session_revocations
            .revoke(actor, subject, revoked_before_s)
            .await?;
        if let Some(gateway) = &self.gateway {
            gateway
                .connections
                .bus
                .close_sessions(actor, subject)
                .await?;
        }
        let revoked_before_ms = revoked_before_s * 1000;
        self.session_events.record(SessionRevocation {
            actor: actor.clone(),
            subject: subject.map(str::to_owned),
            revoked_before_ms,
            at_ms: SystemClock.now_ms()?,
        });
        wait_until(revoked_before_ms + CLOCK_SKEW_MS).await?;
        Ok(revoked_before_ms)
    }

    /// Fails with [`SessionRevoked`] when a revocation covers a session issued at `issued_at`.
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
            .revoked_before(actor, subject)
            .await?
        {
            Some(revoked_before) if issued_at < revoked_before => Err(SessionRevoked.into()),
            _ => Ok(()),
        }
    }
}

/// Sessions carry whole-second issue times, so the boundary is the second after the latest time
/// any replica's clock can read now.
fn revocation_boundary(now_ms: i64) -> i64 {
    (now_ms + CLOCK_SKEW_MS) / 1000 + 1
}

async fn wait_until(at_ms: i64) -> Result<()> {
    let remaining = at_ms.saturating_sub(now_ms()?).max(0);
    tokio::time::sleep(Duration::from_millis(remaining as u64)).await;
    Ok(())
}

fn now_ms() -> Result<i64> {
    i64::try_from(SystemClock.now_ms()?).context("session revocation clock overflow")
}

/// A record outlives every session it refuses, so readers ignore its expiry; writers drop expired
/// records.
#[async_trait]
pub(super) trait SessionRevocations: Send + Sync {
    /// Refuses sessions issued before `revoked_before_s` for `subject`, or for every subject.
    async fn revoke(
        &self,
        actor: &ActorKey,
        subject: Option<&str>,
        revoked_before_s: i64,
    ) -> Result<()>;
    /// The latest boundary for the subject's sessions on the actor, whole-actor revocations included.
    async fn revoked_before(&self, actor: &ActorKey, subject: &str) -> Result<Option<i64>>;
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
        revoked_before_s: i64,
    ) -> Result<()> {
        let boundary_ms = revoked_before_s * 1000;
        self.database
            .execute(
                "DELETE FROM durable_actors_session_revocation WHERE expires_at_ms < $1",
                &[&boundary_ms],
            )
            .await?;
        self.database
            .execute(
                "INSERT INTO durable_actors_session_revocation (
                    project_id, actor_name, actor_id, subject, revoked_before_s, expires_at_ms
                 ) VALUES ($1, $2, $3, $4, $5, $6)
                 ON CONFLICT (project_id, actor_name, actor_id, subject) DO UPDATE SET
                    revoked_before_s = GREATEST(
                        durable_actors_session_revocation.revoked_before_s,
                        EXCLUDED.revoked_before_s
                    ),
                    expires_at_ms = GREATEST(
                        durable_actors_session_revocation.expires_at_ms,
                        EXCLUDED.expires_at_ms
                    )",
                &[
                    &actor.project_id,
                    &actor.actor_name,
                    &actor.actor_id,
                    &subject.unwrap_or_default(),
                    &revoked_before_s,
                    &(boundary_ms + RECORD_LIFETIME_MS),
                ],
            )
            .await?;
        Ok(())
    }

    async fn revoked_before(&self, actor: &ActorKey, subject: &str) -> Result<Option<i64>> {
        Ok(self
            .database
            .query_opt(
                "SELECT max(revoked_before_s) AS revoked_before_s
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
            .and_then(|row| row.get("revoked_before_s")))
    }
}

pub(super) struct SqliteSessionRevocations(Arc<Mutex<Connection>>);

impl SqliteSessionRevocations {
    pub(super) async fn open(path: PathBuf) -> Result<Self> {
        let connection = tokio::task::spawn_blocking(move || {
            let connection = Connection::open(path).context("open local session revocations")?;
            connection.execute_batch(
                "CREATE TABLE IF NOT EXISTS session_revocations (
                    project_id TEXT NOT NULL, actor_name TEXT NOT NULL, actor_id TEXT NOT NULL,
                    subject TEXT NOT NULL, revoked_before_s INTEGER NOT NULL,
                    expires_at_ms INTEGER NOT NULL,
                    PRIMARY KEY (project_id, actor_name, actor_id, subject)
                )",
            )?;
            anyhow::Ok(connection)
        })
        .await??;
        Ok(Self(Arc::new(Mutex::new(connection))))
    }

    async fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let connection = self.0.clone();
        tokio::task::spawn_blocking(move || operation(&connection.lock().unwrap())).await?
    }
}

#[async_trait]
impl SessionRevocations for SqliteSessionRevocations {
    async fn revoke(
        &self,
        actor: &ActorKey,
        subject: Option<&str>,
        revoked_before_s: i64,
    ) -> Result<()> {
        let actor = actor.clone();
        let subject = subject.unwrap_or_default().to_owned();
        let boundary_ms = revoked_before_s * 1000;
        self.run(move |connection| {
            connection.execute(
                "DELETE FROM session_revocations WHERE expires_at_ms < ?1",
                params![boundary_ms],
            )?;
            connection.execute(
                "INSERT INTO session_revocations (
                    project_id, actor_name, actor_id, subject, revoked_before_s, expires_at_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT (project_id, actor_name, actor_id, subject) DO UPDATE SET
                    revoked_before_s = max(revoked_before_s, excluded.revoked_before_s),
                    expires_at_ms = max(expires_at_ms, excluded.expires_at_ms)",
                params![
                    actor.project_id,
                    actor.actor_name,
                    actor.actor_id,
                    subject,
                    revoked_before_s,
                    boundary_ms + RECORD_LIFETIME_MS
                ],
            )?;
            Ok(())
        })
        .await
    }

    async fn revoked_before(&self, actor: &ActorKey, subject: &str) -> Result<Option<i64>> {
        let actor = actor.clone();
        let subject = subject.to_owned();
        self.run(move |connection| {
            Ok(connection.query_row(
                "SELECT max(revoked_before_s) FROM session_revocations
                 WHERE project_id = ?1 AND actor_name = ?2 AND actor_id = ?3
                   AND subject IN (?4, '')",
                params![actor.project_id, actor.actor_name, actor.actor_id, subject],
                |row| row.get(0),
            )?)
        })
        .await
    }
}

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
        revoked_before_s: i64,
    ) -> Result<()> {
        let mut records = self.records.lock().unwrap();
        let boundary_ms = revoked_before_s * 1000;
        records.retain(|_, before_s| *before_s * 1000 + RECORD_LIFETIME_MS >= boundary_ms);
        let key = (actor.clone(), subject.unwrap_or_default().to_owned());
        let before_s = records.entry(key).or_insert(revoked_before_s);
        *before_s = (*before_s).max(revoked_before_s);
        Ok(())
    }

    async fn revoked_before(&self, actor: &ActorKey, subject: &str) -> Result<Option<i64>> {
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
