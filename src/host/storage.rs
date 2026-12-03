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
        Bucket, BucketSnapshots, GcsBucket, RapidSnapshots, RuntimeStorage, S3Bucket,
        SnapshotStore, WarmStorage,
        access::{BucketLocation, HostStorageConfig, StorageAccess, StorageToken, StorageTokens},
        s3,
    },
    bundle::{ArtifactSource, GcsArtifacts},
    clock::{Clock, SystemClock},
    control_plane::{ControlPlaneClient, LeaseFence},
    host_leases::{HostLease, HostLeaseRegistry, HostLeaseRequest},
    node_cache::NodeCacheClient,
    ownership::{ActorClaim, SessionCheckpoint},
    storage::WritePlan,
};

pub(crate) struct HostStorage {
    pub runtime: Arc<RuntimeStorage>,
    artifacts: Option<Box<dyn ArtifactSource>>,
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
}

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
        let access = refreshed_access(config.access, client.clone(), stop.clone());
        let forwarding = SlotForwarding::new(&config.bucket, &config.persistence, &access);
        let (runtime, artifacts) = match config.bucket {
            BucketLocation::Gcs {
                bucket,
                artifact_bucket,
            } => {
                let credentials = HostCredentials {
                    access,
                    scope: |tokens| &tokens.ownership,
                };
                let (runtime, storage) = Self::open_gcs(
                    &bucket,
                    config.persistence,
                    credentials,
                    Arc::new(crate::bucket::ControlPlaneManifests::new(client.clone())),
                    warm,
                    &stop,
                    &actor,
                )
                .await?;
                let artifacts = GcsArtifacts {
                    storage,
                    bucket: artifact_bucket,
                };
                (
                    runtime,
                    Some(Box::new(artifacts) as Box<dyn ArtifactSource>),
                )
            }
            BucketLocation::S3 {
                bucket,
                region,
                artifact_bucket,
            } => {
                let s3 = s3::host::client(&region, s3::host::SharedCredentials(access));
                Self::open_s3(
                    &bucket,
                    &artifact_bucket,
                    config.persistence,
                    &s3,
                    client.clone(),
                    &stop,
                    &actor,
                )?
            }
            BucketLocation::File { directory } => {
                ensure!(
                    config.persistence.rapid_settings().is_none(),
                    "Rapid persistence requires cloud storage"
                );
                let authority = Arc::new(crate::bucket::FileBucket::new(directory)?);
                (RuntimeStorage::new(authority, Arc::new(SystemClock))?, None)
            }
        };
        Ok(Self {
            artifacts,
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
        })
    }

    async fn open_gcs(
        bucket: &str,
        persistence: crate::bucket::SnapshotStoreConfig,
        credentials: HostCredentials,
        manifests: Arc<dyn crate::bucket::ManifestStore>,
        warm: Option<WarmStorage>,
        stop: &CancellationToken,
        actor: &ActorKey,
    ) -> Result<(RuntimeStorage, google_cloud_storage::client::Storage)> {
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
        Ok((runtime, objects))
    }

    /// State lives in the archive bucket under Rapid, whose logs go through the control plane.
    fn open_s3(
        bucket: &str,
        artifact_bucket: &str,
        persistence: crate::bucket::SnapshotStoreConfig,
        client: &aws_sdk_s3::Client,
        logs: Arc<ControlPlaneClient>,
        stop: &CancellationToken,
        actor: &ActorKey,
    ) -> Result<(RuntimeStorage, Option<Box<dyn ArtifactSource>>)> {
        let (state, snapshots): (Arc<dyn Bucket>, Arc<dyn SnapshotStore>) =
            match persistence.rapid_settings() {
                Some((_, archive)) => {
                    let state: Arc<dyn Bucket> = Arc::new(S3Bucket::new(archive, client)?);
                    let snapshots = s3::express::snapshots(
                        &persistence,
                        state.clone(),
                        Arc::new(crate::bucket::ControlPlaneManifests::new(logs.clone())),
                        logs,
                        stop.clone(),
                        Some(actor),
                    )?;
                    (state, Arc::new(snapshots))
                }
                None => {
                    let state: Arc<dyn Bucket> = Arc::new(S3Bucket::new(bucket, client)?);
                    (state.clone(), Arc::new(BucketSnapshots(state)))
                }
            };
        let runtime = RuntimeStorage::new(state, Arc::new(SystemClock))?
            .with_persistence(persistence, snapshots)?;
        let artifacts = S3Bucket::new(artifact_bucket, client)?;
        Ok((runtime, Some(Box::new(artifacts))))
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
                self.artifacts
                    .as_deref()
                    .context("artifact storage missing")?,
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
        let drain_deadline = deadline - Duration::from_secs(3);
        let completed = tokio::time::timeout_at(
            drain_deadline,
            self.runtime
                .drain_activation(actor, &self.host, &self.session, drain_deadline),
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
        let released = tokio::time::timeout_at(deadline, self.leases.release_lease(checkpoint))
            .await
            .context("ownership release timed out")
            .and_then(|result| result);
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
        self.forwarding.as_ref()?.storage(&self.observer)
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
        ensure!(
            request.id == self.host && request.session_id == self.session,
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
        ensure!(
            *host == self.host && session == self.session,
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
        let claim = self.claim.as_ref().context("ownership claim missing")?;
        let cached = crate::bucket::CachedBase {
            parked: self.find_parked().await,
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
        let base = self.claim.as_ref()?.record.base.as_ref()?;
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

/// What the node needs to restore a Rapid actor's database with its host's own scope.
struct SlotForwarding {
    bucket: String,
    persistence: crate::bucket::SnapshotStoreConfig,
    access: SharedAccess,
    region: Option<String>,
}

impl SlotForwarding {
    fn new(
        location: &BucketLocation,
        persistence: &crate::bucket::SnapshotStoreConfig,
        access: &SharedAccess,
    ) -> Option<Self> {
        persistence.rapid_settings()?;
        let (bucket, region) = match location {
            BucketLocation::Gcs { bucket, .. } => (bucket, None),
            BucketLocation::S3 { bucket, region, .. } => (bucket, Some(region.clone())),
            BucketLocation::File { .. } => return None,
        };
        Some(Self {
            bucket: bucket.clone(),
            persistence: persistence.clone(),
            access: access.clone(),
            region,
        })
    }

    fn storage(&self, client: &ControlPlaneClient) -> Option<crate::node_cache::SlotStorage> {
        let access = self.access.read().unwrap();
        let aws = match &self.region {
            Some(region) => Some(crate::node_cache::AwsSlotAccess {
                region: region.clone(),
                credentials: access.aws.clone()?,
            }),
            None => None,
        };
        let access_token = match &aws {
            Some(_) => String::new(),
            None => access.tokens.as_ref()?.state.access_token.clone(),
        };
        Some(crate::node_cache::SlotStorage {
            bucket: self.bucket.clone(),
            persistence: self.persistence.clone(),
            access_token,
            control_plane_token: client.token().ok(),
            aws,
        })
    }
}

type SharedAccess = Arc<std::sync::RwLock<StorageAccess>>;

/// The host's storage credentials, refreshed through its control plane before they or the
/// host's own token expire.
fn refreshed_access(
    access: StorageAccess,
    client: Arc<ControlPlaneClient>,
    stop: CancellationToken,
) -> SharedAccess {
    let shared = Arc::new(std::sync::RwLock::new(access));
    let refreshed = shared.clone();
    tokio::spawn(async move {
        loop {
            let now = SystemClock.now_ms().unwrap_or(u64::MAX);
            let host_expiry = client.token_expires_at_ms().unwrap_or(now);
            let expires = refreshed
                .read()
                .unwrap()
                .expires_at_ms()
                .map_or(host_expiry, |expires| expires.min(host_expiry));
            let delay = Duration::from_millis(
                expires
                    .saturating_sub(now.saturating_add(30_000))
                    .clamp(1_000, 600_000),
            );
            tokio::select! { _ = stop.cancelled() => return, _ = tokio::time::sleep(delay) => {} }
            match client.refresh_storage_access().await {
                Ok(access) => *refreshed.write().unwrap() = access,
                Err(error) => tracing::warn!(%error, "could not refresh host storage credentials"),
            }
        }
    });
    shared
}

#[derive(Clone)]
struct HostCredentials {
    access: SharedAccess,
    scope: fn(&StorageTokens) -> &StorageToken,
}
impl std::fmt::Debug for HostCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HostCredentials")
    }
}
impl HostCredentials {
    fn scoped(&self, scope: fn(&StorageTokens) -> &StorageToken) -> Credentials {
        Self {
            access: self.access.clone(),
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
        let stored = self.access.read().unwrap();
        let token = stored.tokens.as_ref().map(self.scope).ok_or_else(|| {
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
