use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use google_cloud_auth::credentials::{CacheableResource, Credentials, CredentialsProvider};
use tokio_util::sync::CancellationToken;

use super::{
    HostId,
    actor_database::{ActorActivation, ActorStorage},
};
use crate::{
    actor::ActorKey,
    bucket::{
        BucketSnapshots, GcsBucket, RapidSnapshots, RuntimeStorage, SnapshotStore, WarmStorage,
        access::{HostStorageConfig, StorageToken, StorageTokens},
    },
    clock::{Clock, SystemClock},
    control_plane::{ControlPlaneClient, LeaseFence},
    host_leases::{HostLease, HostLeaseRegistry, HostLeaseRequest},
    node_cache::NodeCacheClient,
    ownership::{ActorClaim, SessionCheckpoint},
    storage::WritePlan,
};

pub(crate) struct HostStorage {
    pub runtime: Arc<RuntimeStorage>,
    objects: Option<google_cloud_storage::client::Storage>,
    pub(super) stop: CancellationToken,
    observer: Arc<ControlPlaneClient>,
    leases: Arc<dyn HostLeases>,
    host: HostId,
    session: String,
    region: String,
    actor: ActorKey,
    claim: Option<ActorClaim>,
    node_cache: Option<NodeCacheClient>,
    /// What the node needs to restore this Rapid actor's database with the host's scope.
    forwarding: Option<SlotForwarding>,
    activation: Mutex<Option<ActorActivation>>,
    /// Whether sealing found a new base due, for the park that follows.
    base_due: std::sync::atomic::AtomicBool,
    fence: Mutex<LeaseFence>,
    lease: Mutex<Option<HostLease>>,
    renewal: tokio::sync::Mutex<()>,
    credentials: Option<HostCredentials>,
    /// The checkpoint this host sealed and released ownership with, kept while it is suspended.
    sealed: Mutex<Option<SessionCheckpoint>>,
    /// The session a suspended host resumed into, replacing the one it was assigned.
    resumed: Mutex<Option<ResumedSession>>,
}

#[derive(Clone)]
struct ResumedSession {
    host: HostId,
    session: String,
    claim: ActorClaim,
    base: Option<crate::storage::SnapshotRef>,
}

/// A suspended host was asked to resume with a claim whose base is not the checkpoint it sealed.
#[derive(Debug)]
pub(crate) struct StaleSuspension;

impl std::fmt::Display for StaleSuspension {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("the claim's base is not the checkpoint this host sealed")
    }
}
impl std::error::Error for StaleSuspension {}

impl HostStorage {
    pub async fn new(
        config: HostStorageConfig,
        host: HostId,
        session: String,
        client: Arc<ControlPlaneClient>,
        stop: CancellationToken,
        warm: Option<WarmStorage>,
        actor: ActorKey,
    ) -> Result<Self> {
        let credentials = HostCredentials::new(config.tokens, client.clone(), stop.clone());
        let kept = credentials.clone();
        let mut forwarding = None;
        let (runtime, objects) = match config.bucket {
            crate::bucket::access::BucketLocation::Gcs { bucket, .. } => {
                if config.persistence.rapid_settings().is_some() {
                    forwarding = Some(SlotForwarding {
                        bucket: bucket.clone(),
                        persistence: config.persistence.clone(),
                        credentials: credentials.clone(),
                    });
                }
                Self::open_gcs(
                    &bucket,
                    config.persistence,
                    credentials,
                    Arc::new(crate::bucket::ControlPlaneManifests::new(client.clone())),
                    warm,
                    &stop,
                    &actor,
                )
                .await?
            }
            crate::bucket::access::BucketLocation::File { directory } => {
                ensure!(
                    config.persistence.rapid_settings().is_none(),
                    "Rapid persistence requires GCS"
                );
                let authority = Arc::new(crate::bucket::FileBucket::new(directory)?);
                (RuntimeStorage::new(authority, Arc::new(SystemClock))?, None)
            }
        };
        Ok(Self {
            objects,
            leases: client.clone(),
            observer: client,
            stop,
            runtime: Arc::new(runtime),
            host,
            session,
            region: config.region,
            actor,
            claim: None,
            node_cache: None,
            forwarding,
            activation: Mutex::new(None),
            base_due: std::sync::atomic::AtomicBool::new(false),
            fence: Mutex::new(LeaseFence::default()),
            lease: Mutex::new(None),
            renewal: tokio::sync::Mutex::new(()),
            credentials: Some(kept),
            sealed: Mutex::new(None),
            resumed: Mutex::new(None),
        })
    }

    /// Adopts the session a suspended host is resumed into, if its claim builds on exactly the
    /// checkpoint the host sealed: the open database then holds the claim's base.
    pub(super) fn resume(
        &self,
        claim: ActorClaim,
        host: HostId,
        session: String,
        tokens: Option<StorageTokens>,
    ) -> Result<()> {
        let sealed = self.sealed.lock().unwrap().take();
        let digest =
            |base: Option<&crate::storage::SnapshotRef>| base.map(|base| base.digest.clone());
        let matches = sealed.is_some_and(|sealed| {
            digest(sealed.snapshot.as_ref()) == digest(claim.record.base.as_ref())
        });
        if !matches {
            return Err(StaleSuspension.into());
        }
        if let Some(credentials) = &self.credentials {
            *credentials.tokens.write().unwrap() = tokens;
        }
        *self.resumed.lock().unwrap() = Some(ResumedSession {
            host,
            session,
            base: claim.record.base.clone(),
            claim,
        });
        *self.fence.lock().unwrap() = LeaseFence::default();
        *self.lease.lock().unwrap() = None;
        self.base_due
            .store(false, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    fn identity(&self) -> (HostId, String) {
        match &*self.resumed.lock().unwrap() {
            Some(resumed) => (resumed.host.clone(), resumed.session.clone()),
            None => (self.host.clone(), self.session.clone()),
        }
    }

    fn claim(&self) -> Option<ActorClaim> {
        match &*self.resumed.lock().unwrap() {
            Some(resumed) => Some(resumed.claim.clone()),
            None => self.claim.clone(),
        }
    }

    async fn open_gcs(
        bucket: &str,
        persistence: crate::bucket::SnapshotStoreConfig,
        credentials: HostCredentials,
        manifests: Arc<dyn crate::bucket::ManifestStore>,
        warm: Option<WarmStorage>,
        stop: &CancellationToken,
        actor: &ActorKey,
    ) -> Result<(
        RuntimeStorage,
        Option<google_cloud_storage::client::Storage>,
    )> {
        let ownership = credentials.scoped(|tokens| &tokens.ownership);
        let state = credentials.scoped(|tokens| &tokens.state);
        let (authority, state) = match warm {
            Some(warm) => (
                warm.ownership.bind(bucket, ownership)?,
                warm.state.bind(bucket, state)?,
            ),
            None => tokio::try_join!(
                GcsBucket::with_credentials(bucket, ownership),
                GcsBucket::with_credentials(bucket, state),
            )?,
        };
        let snapshots: Arc<dyn SnapshotStore> = match persistence.rapid_settings() {
            Some(_) => Arc::new(RapidSnapshots::gcs(
                &persistence,
                state.clients(),
                manifests,
                stop.clone(),
                Some(actor),
            )?),
            None => Arc::new(BucketSnapshots(Arc::new(state))),
        };
        let objects = authority.clients().storage;
        let runtime = RuntimeStorage::new(Arc::new(authority), Arc::new(SystemClock))?
            .with_persistence(persistence, snapshots)?;
        Ok((runtime, Some(objects)))
    }

    pub(crate) async fn install_code(
        &self,
        artifact: &crate::bundle::ActorBundle,
        cache: Option<&NodeCacheClient>,
    ) -> Result<()> {
        let started = Instant::now();
        let cache_hits = artifact
            .install(
                std::path::Path::new("/customer"),
                self.objects
                    .as_ref()
                    .context("GCS artifact client missing")?,
                cache,
            )
            .await?;
        tracing::info!(
            event = "actor_code_installed",
            files = artifact.files.len(),
            cache_hits,
            duration_ms = started.elapsed().as_secs_f64() * 1000.0
        );
        Ok(())
    }

    pub(crate) fn with_claim(mut self, claim: ActorClaim) -> Self {
        self.claim = Some(claim);
        self
    }

    pub(crate) fn with_node_cache(mut self, node_cache: Option<NodeCacheClient>) -> Self {
        self.node_cache = node_cache;
        self
    }

    pub(super) fn current_lease(&self) -> Result<HostLease> {
        self.ensure_authority()?;
        self.lease
            .lock()
            .unwrap()
            .clone()
            .context("activation lease missing")
    }

    pub(super) async fn get_alarm(&self) -> Result<Option<i64>> {
        self.ensure_authority()?;
        let timestamp_ms = self.observer.get_alarm().await?;
        self.ensure_authority()?;
        Ok(timestamp_ms)
    }

    pub(super) async fn update_alarm(&self, timestamp_ms: Option<i64>) -> Result<()> {
        self.ensure_authority()?;
        self.observer.update_alarm(timestamp_ms).await?;
        self.ensure_authority()
    }

    pub(super) async fn finish(&self, deadline: tokio::time::Instant) -> Result<()> {
        let started = Instant::now();
        let actor = &self.actor;
        let (host, session) = self.identity();
        let drain_deadline = deadline - Duration::from_secs(3);
        let completed = tokio::time::timeout_at(
            drain_deadline,
            self.runtime
                .drain_activation(actor, &host, &session, drain_deadline),
        )
        .await
        .context("snapshot drain timed out")
        .and_then(|result| result);
        let checkpoint = match completed {
            Ok(checkpoint) => Some(checkpoint),
            Err(error) => {
                tracing::warn!(%error, "clean session shutdown deferred to recovery");
                None
            }
        };
        let sealed = checkpoint.is_some();
        self.base_due.store(
            checkpoint.as_ref().is_some_and(|sealed| sealed.base_due()),
            std::sync::atomic::Ordering::SeqCst,
        );
        let storage_ms = started.elapsed().as_secs_f64() * 1000.0;
        let release_started = Instant::now();
        self.fence.lock().unwrap().fenced = true;
        // The ownership CAS prevents an in-flight renewal from reviving the released lease.
        let released =
            tokio::time::timeout_at(deadline, self.leases.release_lease(checkpoint.clone()))
                .await
                .context("ownership release timed out")
                .and_then(|result| result);
        if released.is_ok() {
            *self.sealed.lock().unwrap() = checkpoint;
        }
        tracing::info!(
            event = "host_storage_shutdown",
            sealed = sealed && released.is_ok(),
            released = released.is_ok(),
            error = released.as_ref().err().map(|error| format!("{error:#}")),
            storage_ms,
            release_ms = release_started.elapsed().as_secs_f64() * 1000.0,
            duration_ms = started.elapsed().as_secs_f64() * 1000.0
        );
        released
    }
}

#[async_trait]
impl ActorStorage for HostStorage {
    async fn get_alarm(&self) -> Result<Option<i64>> {
        HostStorage::get_alarm(self).await
    }

    fn base_due(&self) -> bool {
        self.base_due.load(std::sync::atomic::Ordering::SeqCst)
    }

    async fn restored_in_slot(
        &self,
        snapshot: &crate::storage::VerifiedSnapshot,
        restored: &crate::node_cache::SlotRestored,
    ) -> Result<()> {
        self.runtime
            .restored_elsewhere(snapshot, restored.progress, restored.base)
            .await
    }

    fn slot_storage(&self) -> Option<crate::node_cache::SlotStorage> {
        let forwarding = self.forwarding.as_ref()?;
        let tokens = forwarding.credentials.tokens.read().unwrap();
        Some(crate::node_cache::SlotStorage {
            bucket: forwarding.bucket.clone(),
            persistence: forwarding.persistence.clone(),
            access_token: tokens.as_ref()?.state.access_token.clone(),
            control_plane_token: self.observer.token().ok(),
        })
    }

    async fn update_alarm(&self, timestamp_ms: Option<i64>) -> Result<()> {
        HostStorage::update_alarm(self, timestamp_ms).await
    }

    fn full_snapshots(&self) -> Option<Duration> {
        // Rapid checkpoints keep restores short, so its write path never carries a full copy.
        match self.runtime.persistence.rapid_settings() {
            Some(_) => None,
            None => Some(crate::litestream::FULL_SNAPSHOT_INTERVAL),
        }
    }

    fn resume_parent(
        &self,
        head: &crate::storage::SnapshotRef,
    ) -> Result<Option<crate::storage::SnapshotRef>> {
        if self.runtime.persistence.rapid_settings().is_none() {
            return Ok(None);
        }
        Ok(Some(head.clone()))
    }

    fn ensure_authority(&self) -> Result<()> {
        ensure!(
            !self.stop.is_cancelled(),
            "host session is permanently fenced"
        );
        self.fence
            .lock()
            .map_err(|_| anyhow::anyhow!("lease fence poisoned"))?
            .check(Instant::now())
    }

    async fn acquire_actor(&self) -> Result<ActorActivation> {
        self.ensure_authority()?;
        if let Some(activation) = self.activation.lock().unwrap().take() {
            return Ok(activation);
        }
        let lease = self
            .lease
            .lock()
            .unwrap()
            .clone()
            .context("host lease missing")?;
        let loaded = self
            .runtime
            .activate_actor(&self.actor, &lease, &self.region)
            .await?;
        self.ensure_authority()?;
        Ok(ActorActivation {
            owner_epoch: loaded.placement.owner_epoch,
            state_version: loaded.placement.state_version,
            state: loaded.state,
            head: loaded.head,
        })
    }

    async fn load_actor_state(
        &self,
        epoch: u64,
    ) -> Result<(u64, Option<crate::storage::VerifiedSnapshot>)> {
        self.ensure_authority()?;
        let lease = self
            .lease
            .lock()
            .unwrap()
            .clone()
            .context("host lease missing")?;
        let loaded = self
            .runtime
            .load_owned_actor(&self.actor, &lease, epoch)
            .await?;
        self.ensure_authority()?;
        Ok((loaded.placement.state_version, loaded.state))
    }

    async fn read_sqlite(
        &self,
        snapshot: &crate::storage::VerifiedSnapshot,
    ) -> Result<crate::bucket::RestoredSqlite> {
        self.ensure_authority()?;
        self.runtime.read_sqlite(snapshot.clone(), None).await
    }

    async fn prepare_state_write(&self, epoch: u64, version: u64) -> Result<WritePlan> {
        self.ensure_authority()?;
        let lease = self
            .lease
            .lock()
            .unwrap()
            .clone()
            .context("host lease missing")?;
        let ticket = self
            .runtime
            .prepare_actor_write(
                &self.actor,
                &lease,
                epoch,
                version.checked_add(1).context("state version overflow")?,
            )
            .await?;
        self.ensure_authority()?;
        Ok(ticket)
    }
}

#[async_trait]
impl HostLeaseRegistry for HostStorage {
    async fn register(&self, request: &HostLeaseRequest) -> Result<HostLease> {
        let (host, session) = self.identity();
        ensure!(
            request.id == host && request.session_id == session,
            "host lease scope mismatch"
        );
        let _renewal = self.renewal.lock().await;
        let started = Instant::now();
        self.fence.lock().unwrap().begin(started)?;
        let started_ms = SystemClock.now_ms()?;
        let first = self.lease.lock().unwrap().is_none();
        let lease = if first {
            // A claim has no route until its host names one.
            let lease = HostLease {
                route: request.route.clone(),
                ..self.activate().await?
            };
            self.runtime.renewed(&self.actor, &lease)?;
            lease
        } else {
            let lease = self.leases.renew_lease(request).await?;
            self.runtime.renewed(&self.actor, &lease)?;
            lease
        };
        // A claimed lease began before this host started, so it can end sooner than a renewal's.
        let remaining_ms = lease
            .expires_at_ms
            .saturating_sub(started_ms)
            .min(request.duration_ms);
        self.fence.lock().unwrap().confirm(
            started,
            Duration::from_millis(remaining_ms),
            Instant::now(),
        )?;
        self.lease.lock().unwrap().replace(lease.clone());
        Ok(lease)
    }
    async fn unregister(&self, host: &HostId, session: &str) -> Result<()> {
        let (current, current_session) = self.identity();
        ensure!(
            *host == current && session == current_session,
            "host lease scope mismatch"
        );
        self.finish(tokio::time::Instant::now() + Duration::from_secs(25))
            .await
    }
}

impl HostStorage {
    /// Starts the claimed session. When this node parked the database at the claim's base, the host
    /// reopens that file and needs neither the base's snapshot nor its checkpoint.
    async fn activate(&self) -> Result<HostLease> {
        let claim = self.claim().context("ownership claim missing")?;
        let claim = &claim;
        let resumed = self.resumed.lock().unwrap().clone();
        let cached = crate::bucket::CachedBase {
            parked: match resumed {
                Some(resumed) => resumed.base,
                None => self.find_parked().await,
            },
        };
        let loaded = match self.runtime.adopt(claim, &cached).await {
            Ok(loaded) => loaded,
            Err(error) => {
                let unchanged = SessionCheckpoint {
                    snapshot: claim.record.base.clone(),
                    progress: claim.progress,
                };
                if let Err(release) = self.leases.release_lease(Some(unchanged)).await {
                    tracing::warn!(%release, "failed activation lease release deferred to recovery");
                }
                return Err(error);
            }
        };
        *self.activation.lock().unwrap() = Some(ActorActivation {
            owner_epoch: loaded.placement.owner_epoch,
            state_version: loaded.placement.state_version,
            state: loaded.state,
            head: loaded.head,
        });
        Ok(loaded.placement.lease)
    }

    async fn find_parked(&self) -> Option<crate::storage::SnapshotRef> {
        let cache = self.node_cache.as_ref()?;
        cache.slot_database()?;
        let claim = self.claim()?;
        let base = claim.record.base.as_ref()?;
        match cache.is_parked(&base.digest).await {
            Ok(parked) => parked.then(|| base.clone()),
            Err(error) => {
                tracing::warn!(error = %format!("{error:#}"), "parked database lookup failed");
                None
            }
        }
    }
}

/// Where a host renews and releases the lease its control plane claimed for it.
#[async_trait]
pub(crate) trait HostLeases: Send + Sync {
    async fn renew_lease(&self, request: &HostLeaseRequest) -> Result<HostLease>;
    async fn release_lease(&self, checkpoint: Option<SessionCheckpoint>) -> Result<()>;
}

#[async_trait]
impl HostLeases for ControlPlaneClient {
    async fn renew_lease(&self, request: &HostLeaseRequest) -> Result<HostLease> {
        ControlPlaneClient::renew_lease(self, request).await
    }

    async fn release_lease(&self, checkpoint: Option<SessionCheckpoint>) -> Result<()> {
        ControlPlaneClient::release_lease(self, checkpoint).await
    }
}

struct SlotForwarding {
    bucket: String,
    persistence: crate::bucket::SnapshotStoreConfig,
    credentials: HostCredentials,
}

#[derive(Clone)]
struct HostCredentials {
    tokens: Arc<std::sync::RwLock<Option<StorageTokens>>>,
    scope: fn(&StorageTokens) -> &StorageToken,
}
impl std::fmt::Debug for HostCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HostCredentials")
    }
}
impl HostCredentials {
    fn new(
        tokens: Option<StorageTokens>,
        client: Arc<ControlPlaneClient>,
        stop: CancellationToken,
    ) -> Self {
        let credentials = Self {
            tokens: Arc::new(std::sync::RwLock::new(tokens)),
            scope: |tokens| &tokens.ownership,
        };
        let refreshed = credentials.tokens.clone();
        tokio::spawn(async move {
            loop {
                let now = SystemClock.now_ms().unwrap_or(u64::MAX);
                let host_expiry = client.token_expires_at_ms().unwrap_or(now);
                let expires = refreshed
                    .read()
                    .unwrap()
                    .as_ref()
                    .map_or(host_expiry, |tokens| {
                        tokens
                            .ownership
                            .expires_at_ms
                            .min(tokens.state.expires_at_ms)
                            .min(host_expiry)
                    });
                let delay = Duration::from_millis(
                    expires
                        .saturating_sub(now.saturating_add(30_000))
                        .clamp(1_000, 600_000),
                );
                tokio::select! { _ = stop.cancelled() => return, _ = tokio::time::sleep(delay) => {} }
                match client.refresh_storage_access().await {
                    Ok(tokens) => {
                        *refreshed.write().unwrap() = tokens;
                    }
                    Err(error) => {
                        tracing::warn!(%error, "could not refresh host storage credentials")
                    }
                }
            }
        });
        credentials
    }

    fn scoped(&self, scope: fn(&StorageTokens) -> &StorageToken) -> Credentials {
        Self {
            tokens: self.tokens.clone(),
            scope,
        }
        .into()
    }
}
impl CredentialsProvider for HostCredentials {
    async fn headers(
        &self,
        _: axum::http::Extensions,
    ) -> std::result::Result<
        CacheableResource<axum::http::HeaderMap>,
        google_cloud_auth::errors::CredentialsError,
    > {
        let stored = self.tokens.read().unwrap();
        let token = stored.as_ref().map(self.scope).ok_or_else(|| {
            google_cloud_auth::errors::CredentialsError::from_msg(false, "GCS credentials missing")
        })?;
        crate::bucket::bearer_headers(&token.access_token)
    }
    async fn universe_domain(&self) -> Option<String> {
        Some("googleapis.com".into())
    }
}

#[cfg(test)]
#[path = "../../tests/unit/host/storage.rs"]
mod tests;
