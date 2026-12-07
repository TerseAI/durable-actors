use super::*;
use crate::host::HostId;

impl SparePool {
    pub(super) async fn forget_stopped(&self) -> Result<()> {
        // Capture identities before observing Kubernetes so concurrent activations are never pruned.
        let rows = self.store.0.connection().await?.query(
            "SELECT name, handle FROM durable_actors_spares WHERE status IN ('ready', 'active') AND kind = $1",
            &[&self.config.kind.as_str()],
        ).await?;
        let spares = rows.iter().map(decode_handle).collect::<Result<Vec<_>>>()?;
        if spares.is_empty() {
            return Ok(());
        }
        let stopped = tokio::time::timeout(
            Duration::from_secs(30),
            self.provider.stopped_spares(&spares),
        )
        .await
        .context("sandbox inspection timed out")??;
        let forgotten = self.store.0.connection().await?.query(
            "DELETE FROM durable_actors_spares WHERE status IN ('ready', 'active') AND kind = $1 AND handle::json->>'resourceId' = ANY($2) \
             RETURNING name, host_id, project_id, actor_name, actor_id",
            &[&self.config.kind.as_str(), &stopped],
        ).await?;
        self.release_leases(&forgotten).await;
        Ok(())
    }

    /// A stopped host cannot give up its lease, which keeps its actor from starting elsewhere
    /// until the lease expires.
    pub(super) async fn release_leases(&self, forgotten: &[tokio_postgres::Row]) {
        let Some(leases) = &self.abandoned_leases else {
            return;
        };
        for (actor, host, session) in forgotten.iter().filter_map(assigned_host) {
            if let Err(error) = leases.release(&actor, &host, &session).await {
                warn!(error = %format!("{error:#}"), host = host.as_str(), "stopped host's lease not released");
            }
        }
    }
}

/// The actor, host and session of a sandbox that was started for an actor.
fn assigned_host(row: &tokio_postgres::Row) -> Option<(ActorKey, HostId, String)> {
    let session = crate::sandbox::actor_sandbox_session(row.get("name"))?;
    let actor = ActorKey {
        project_id: row.get::<_, Option<String>>("project_id")?,
        actor_name: row.get::<_, Option<String>>("actor_name")?,
        actor_id: row.get::<_, Option<String>>("actor_id")?,
    };
    let host = HostId::new(row.get::<_, Option<String>>("host_id")?);
    Some((actor, host, session.to_owned()))
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/pool_cleanup.rs"]
mod tests;
