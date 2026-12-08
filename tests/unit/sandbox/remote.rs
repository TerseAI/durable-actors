use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Cluster {
    creates: AtomicUsize,
    claims: AtomicUsize,
    retires: AtomicUsize,
}
#[async_trait]
impl SandboxCluster for Cluster {
    async fn stopped_spares(&self, _: &[crate::sandbox::SpareHandle]) -> Result<Vec<String>> {
        Ok(Vec::new())
    }
    async fn create_spare(&self, _: &CreateSpareRequest) -> Result<SpareHandle> {
        self.creates.fetch_add(1, Ordering::SeqCst);
        anyhow::bail!("unexpected pod creation")
    }
    fn claimed(&self, _: &SpareHandle) {
        self.claims.fetch_add(1, Ordering::SeqCst);
    }
    async fn retire_spare(&self, _: &SpareHandle) -> Result<()> {
        self.retires.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

fn customer_secrets() -> CustomerSecrets {
    serde_json::from_value(serde_json::json!({"CUSTOMER_SECRET": "assigned-secret"})).unwrap()
}

#[derive(Default)]
struct Secrets {
    resolved: AtomicUsize,
}
#[async_trait]
impl SecretResolver for Secrets {
    async fn resolve(&self, project_id: &str, revision: &[String]) -> Result<CustomerSecrets> {
        assert_eq!(project_id, "project");
        assert_eq!(revision, ["customer"]);
        self.resolved.fetch_add(1, Ordering::SeqCst);
        Ok(customer_secrets())
    }
}
struct Assign;
#[async_trait]
impl HostAssignment for Assign {
    async fn assign(
        &self,
        spare: &SpareHandle,
        environment: HashMap<String, String>,
        secrets: CustomerSecrets,
        _: Option<assignment::InitialOperation>,
    ) -> Result<ActorHostHandle> {
        assert_eq!(
            environment["DURABLE_ACTORS_ENTRYPOINT"],
            "/customer/actors.mjs"
        );
        assert!(environment["DURABLE_ACTORS_CODE_ARTIFACT"].starts_with("gcs:"));
        assert_eq!(secrets, customer_secrets());
        assert!(
            environment
                .values()
                .all(|value| !value.contains("assigned-secret")),
            "secrets travel apart from the environment"
        );
        let host = HostId::new(environment["DURABLE_ACTORS_HOST_ID"].clone());
        Ok(ActorHostHandle {
            initial_reply: None,
            lease: Some(crate::host_leases::HostLease {
                id: host.clone(),
                session_id: environment["DURABLE_ACTORS_SESSION_ID"].clone(),
                route: spare.route.clone(),
                expires_at_ms: 9999999999999,
            }),
            owner_epoch: 3,
            host_id: host,
            route: spare.route.clone(),
            canonical_region: spare.canonical_region.clone(),
            provisioning: None,
        })
    }
}

#[tokio::test]
async fn prewarmed_assignment_uses_ready_host_without_creating_a_pod() -> Result<()> {
    let cluster = Arc::new(Cluster {
        creates: AtomicUsize::new(0),
        claims: AtomicUsize::new(0),
        retires: AtomicUsize::new(0),
    });
    let provider = RemoteSandboxProvider {
        prestarts: Default::default(),
        secret_fetches: Default::default(),
        name: "gke",
        cluster: cluster.clone(),
        secrets: Arc::new(Secrets::default()),
        assignment: Arc::new(Assign),
    };
    let request = request()?;
    let result = provider.ensure_host(&request).await?;
    assert_eq!(result.owner_epoch, 3);
    let provisioning = result.provisioning.unwrap();
    assert!(provisioning.reused);
    assert!(provisioning.secrets_ms.is_some());
    assert_eq!(cluster.creates.load(Ordering::SeqCst), 0);
    assert_eq!(cluster.claims.load(Ordering::SeqCst), 1);
    Ok(())
}

fn request() -> Result<EnsureHostRequest> {
    let manifest = crate::bundle::ActorBundle {
        bucket: "code-bucket".into(),
        files: vec![crate::bundle::BundleFile {
            path: "actors.mjs".into(),
            object: "code/actors.mjs".into(),
            generation: 1,
            sha256: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".into(),
        }],
    };
    Ok(EnsureHostRequest {
        initial_operation: None,
        ownership_claim: None,
        actor: Some(crate::actor::ActorKey {
            project_id: "project".into(),
            actor_name: "Counter".into(),
            actor_id: "one".into(),
        }),
        code_snapshot: Some(manifest.encode()?),
        spare: Some(SpareHandle {
            node: String::new(),
            control_route: "http://10.0.0.1:7102".into(),
            control_token: "token".into(),
            name: "warm".into(),
            resource_id: "sandboxes/warm/uid".into(),
            route: "http://10.0.0.1:7101".into(),
            canonical_region: "north-america-west".into(),
        }),
        resources: ResourceLimits::default(),
        runtime_config: Some("{}".into()),
        host_config_key: "cfg.test".into(),
        canonical_region: "north-america-west".into(),
        host_id: HostId::new("host.v3.test.one"),
        session_id: uuid::Uuid::new_v4().to_string(),
        host_token: "host-jwt".into(),
        slot_token: None,
        preferred_node: None,
        jwt_public_keys: "{}".into(),
        otlp_endpoint: None,
        control_plane_url: "http://control:7100".into(),
        jwt_issuer: "issuer".into(),
        invocation_jwt_audience: "invoke".into(),
        image_ref: "registry/runtime@sha256:abc".into(),
        working_directory: "/customer".into(),
        actor_entrypoint: Some("/customer/actors.mjs".into()),
        secret_refs: vec!["customer".into()],
        host_idle_timeout_ms: 10000,
    })
}

#[test]
fn a_host_in_a_sandbox_created_for_it_gets_a_token_naming_its_slot() -> Result<()> {
    let mut request = request()?;
    let spare = request.spare.take().unwrap();
    let environment = assignment_environment(&request, &spare)?;
    assert_eq!(environment["DURABLE_ACTORS_HOST_TOKEN"], "host-jwt");

    request.slot_token = Some(crate::sandbox::SlotToken(Arc::new(|slot| {
        Ok(format!("host-jwt-in-{slot}"))
    })));
    let environment = assignment_environment(&request, &spare)?;

    assert_eq!(environment["DURABLE_ACTORS_HOST_TOKEN"], "host-jwt-in-uid");
    Ok(())
}

#[test]
fn python_assignment_uses_its_manifest_entrypoint() -> Result<()> {
    let mut request = request()?;
    request.resources.cpu_millis = 500;
    request.resources.memory_mib = 512;
    let mut manifest = crate::bundle::ActorBundle::decode(request.code_snapshot.as_ref().unwrap())?;
    manifest.files[0].path = "actors.pyz".into();
    request.code_snapshot = Some(manifest.encode()?);
    request.actor_entrypoint = Some("actors.pyz".into());
    let environment = assignment_environment(&request, request.spare.as_ref().unwrap())?;
    assert_eq!(
        environment["DURABLE_ACTORS_ENTRYPOINT"],
        "/customer/actors.pyz"
    );
    assert_eq!(
        serde_json::from_str::<crate::sandbox::ResourceLimits>(
            &environment["DURABLE_ACTORS_HOST_RESOURCES"]
        )?,
        request.resources
    );
    Ok(())
}

struct ExpiredAssignment;
#[async_trait]
impl HostAssignment for ExpiredAssignment {
    async fn assign(
        &self,
        spare: &SpareHandle,
        environment: HashMap<String, String>,
        secrets: CustomerSecrets,
        _: Option<assignment::InitialOperation>,
    ) -> Result<ActorHostHandle> {
        let mut handle = Assign.assign(spare, environment, secrets, None).await?;
        handle.lease.as_mut().unwrap().expires_at_ms = 0;
        Ok(handle)
    }
}

#[tokio::test]
async fn assignment_rejects_a_host_whose_lease_expired_before_its_reply() -> Result<()> {
    let provider = RemoteSandboxProvider {
        prestarts: Default::default(),
        secret_fetches: Default::default(),
        name: "gke",
        secrets: Arc::new(Secrets::default()),
        cluster: Arc::new(Cluster {
            creates: AtomicUsize::new(0),
            claims: AtomicUsize::new(0),
            retires: AtomicUsize::new(0),
        }),
        assignment: Arc::new(ExpiredAssignment),
    };
    assert!(provider.ensure_host(&request()?).await.is_err());
    Ok(())
}

#[tokio::test]
async fn modal_assignment_failure_retires_the_claimed_spare() -> Result<()> {
    let cluster = Arc::new(Cluster {
        creates: AtomicUsize::new(0),
        claims: AtomicUsize::new(0),
        retires: AtomicUsize::new(0),
    });
    let provider = RemoteSandboxProvider {
        prestarts: Default::default(),
        secret_fetches: Default::default(),
        name: "modal",
        secrets: Arc::new(Secrets::default()),
        cluster: cluster.clone(),
        assignment: Arc::new(ExpiredAssignment),
    };
    assert!(provider.ensure_host(&request()?).await.is_err());
    assert_eq!(cluster.retires.load(Ordering::SeqCst), 1);
    assert_eq!(cluster.creates.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn modal_assignment_delivers_resolved_project_secrets() -> Result<()> {
    let mut provider = RemoteSandboxProvider::new(
        "modal",
        Arc::new(Cluster {
            creates: AtomicUsize::new(0),
            claims: AtomicUsize::new(0),
            retires: AtomicUsize::new(0),
        }),
        Arc::new(Secrets::default()),
        HostConnections::new()?,
    )?;
    provider.assignment = Arc::new(Assign);
    let request = request()?;
    let result = provider.ensure_host(&request).await?;
    let provisioning = result.provisioning.unwrap();
    assert_eq!(provisioning.provider, "modal");
    assert!(provisioning.reused);
    assert_eq!(provisioning.resource_id, request.spare.unwrap().resource_id);
    Ok(())
}

struct UnavailableSecrets;
#[async_trait]
impl SecretResolver for UnavailableSecrets {
    async fn resolve(&self, _: &str, _: &[String]) -> Result<CustomerSecrets> {
        anyhow::bail!("secret unavailable")
    }
}

#[tokio::test]
async fn secret_resolution_failure_retires_the_modal_spare_without_assignment() -> Result<()> {
    let cluster = Arc::new(Cluster {
        creates: AtomicUsize::new(0),
        claims: AtomicUsize::new(0),
        retires: AtomicUsize::new(0),
    });
    let provider = RemoteSandboxProvider::new(
        "modal",
        cluster.clone(),
        Arc::new(UnavailableSecrets),
        HostConnections::new()?,
    )?;
    let error = provider.ensure_host(&request()?).await.unwrap_err();
    assert_eq!(error.to_string(), "secret unavailable");
    assert_eq!(cluster.retires.load(Ordering::SeqCst), 1);
    assert_eq!(cluster.creates.load(Ordering::SeqCst), 0);
    Ok(())
}

#[derive(Default)]
struct DeniedStore {
    reads: AtomicUsize,
}
#[async_trait]
impl secrets::SecretStore for DeniedStore {
    async fn resolve(&self, _: &str) -> Result<CustomerSecrets> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        anyhow::bail!("403 Forbidden")
    }
}

struct NoAssignment;
#[async_trait]
impl HostAssignment for NoAssignment {
    async fn assign(
        &self,
        _: &SpareHandle,
        _: HashMap<String, String>,
        _: CustomerSecrets,
        _: Option<assignment::InitialOperation>,
    ) -> Result<ActorHostHandle> {
        panic!("a host without its secrets is not assigned")
    }
}

#[tokio::test]
async fn a_failed_secret_read_assigns_no_sandbox_and_stops_the_next_wake_early() -> Result<()> {
    let store = Arc::new(DeniedStore::default());
    let cluster = Arc::new(Cluster {
        creates: AtomicUsize::new(0),
        claims: AtomicUsize::new(0),
        retires: AtomicUsize::new(0),
    });
    let provider = RemoteSandboxProvider {
        prestarts: Default::default(),
        secret_fetches: Default::default(),
        name: "firecracker",
        cluster: cluster.clone(),
        secrets: Arc::new(secrets::CachedSecrets::new(
            store.clone(),
            Arc::new(secrets::cache::MemorySecretCache::default()),
            Arc::new(secrets::SecretKey::new(&[7; 32])?),
        )),
        assignment: Arc::new(NoAssignment),
    };
    let request = request()?;
    let name = actor_sandbox_name(&request.session_id);

    provider.prefetch_secrets(&name, "project", &request.secret_refs)?;
    let failed = provider.ensure_host(&request).await.unwrap_err();
    assert!(failed.is::<secrets::SecretsUnavailable>());

    let next = provider.prefetch_secrets(&name, "project", &request.secret_refs);
    assert!(next.is_err_and(|error| error.is::<secrets::SecretsUnavailable>()));
    assert!(provider.secret_fetches.lock().unwrap().is_empty());
    assert_eq!(store.reads.load(Ordering::SeqCst), 1);
    assert_eq!(cluster.creates.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn unreadable_assignment_operation_reply_has_an_unknown_outcome() -> Result<()> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let mut request = request()?;
    let spare = request.spare.as_mut().unwrap();
    spare.control_route = format!("http://{}", listener.local_addr()?);
    let routes =
        axum::Router::new().route("/assign", axum::routing::post(|| async { "lost reply" }));
    let server = tokio::spawn(async move { axum::serve(listener, routes).await });
    let assignment = HttpAssignment(HostConnections::new()?);
    let operation = assignment::InitialOperation {
        request: assignment::InitialRequest::Invoke {
            invocation: crate::actor::ActorInvocation {
                actor: request.actor.clone().unwrap(),
                request_id: "first".into(),
                method: "read".into(),
                args: Default::default(),
            },
            grant: None,
        },
        routing_ms: 0.0,
    };
    let error = assignment
        .assign(spare, HashMap::new(), Default::default(), Some(operation))
        .await
        .unwrap_err();
    assert!(error.is::<assignment::AssignmentOutcomeUnknown>());
    let error = assignment
        .assign(spare, HashMap::new(), Default::default(), None)
        .await
        .unwrap_err();
    assert!(!error.is::<assignment::AssignmentOutcomeUnknown>());
    server.abort();
    Ok(())
}

#[tokio::test]
async fn declined_assignment_operation_has_a_known_outcome() -> Result<()> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let mut request = request()?;
    let spare = request.spare.as_mut().unwrap();
    spare.control_route = format!("http://{}", listener.local_addr()?);
    let routes = axum::Router::new().route(
        "/assign",
        axum::routing::post(|| async {
            let long = "é".repeat(3000);
            let decline = serde_json::json!({"reason": "code_load_failed", "message": long});
            (axum::http::StatusCode::CONFLICT, axum::Json(decline))
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, routes).await });
    let operation = assignment::InitialOperation {
        request: assignment::InitialRequest::Invoke {
            invocation: crate::actor::ActorInvocation {
                actor: request.actor.clone().unwrap(),
                request_id: "first".into(),
                method: "read".into(),
                args: Default::default(),
            },
            grant: None,
        },
        routing_ms: 0.0,
    };
    let error = HttpAssignment(HostConnections::new()?)
        .assign(spare, HashMap::new(), Default::default(), Some(operation))
        .await
        .unwrap_err();
    assert!(!error.is::<assignment::AssignmentOutcomeUnknown>());
    let decline = error
        .downcast_ref::<assignment::AssignmentDecline>()
        .context("the host's reason must be kept")?;
    assert_eq!(decline.reason, assignment::DeclineReason::CodeLoadFailed);
    assert_eq!(decline.message, "é".repeat(2048));
    server.abort();
    Ok(())
}

#[tokio::test]
async fn secrets_fetched_ahead_of_the_host_are_the_ones_assigned() -> Result<()> {
    let secrets = Arc::new(Secrets::default());
    let provider = RemoteSandboxProvider {
        prestarts: Default::default(),
        secret_fetches: Default::default(),
        name: "firecracker",
        cluster: Arc::new(Cluster {
            creates: AtomicUsize::new(0),
            claims: AtomicUsize::new(0),
            retires: AtomicUsize::new(0),
        }),
        secrets: secrets.clone(),
        assignment: Arc::new(Assign),
    };
    let request = request()?;
    let name = actor_sandbox_name(&request.session_id);
    provider.prefetch_secrets(&name, "project", &request.secret_refs)?;
    provider.ensure_host(&request).await?;
    assert_eq!(secrets.resolved.load(Ordering::SeqCst), 1);

    provider.prefetch_secrets(&name, "project", &request.secret_refs)?;
    provider.abandon_prestart(&name);
    assert!(provider.secret_fetches.lock().unwrap().is_empty());
    Ok(())
}

/// Starts every sandbox for its actor, as the Firecracker fleet does.
#[derive(Default)]
struct ActorCluster {
    started_with: Mutex<Vec<CustomerSecrets>>,
}
#[async_trait]
impl SandboxCluster for ActorCluster {
    async fn stopped_spares(&self, _: &[SpareHandle]) -> Result<Vec<String>> {
        Ok(Vec::new())
    }
    async fn create_spare(&self, request: &CreateSpareRequest) -> Result<SpareHandle> {
        let placement = request.placement.as_ref().context("placement missing")?;
        let mut started_with = self.started_with.lock().unwrap();
        started_with.push(placement.secrets.clone());
        Ok(SpareHandle {
            name: request.name.clone(),
            ..actor_request()?.spare.unwrap()
        })
    }
    fn starts_for_actors(&self) -> bool {
        true
    }
    async fn retire_spare(&self, _: &SpareHandle) -> Result<()> {
        Ok(())
    }
}

/// A request for a host whose sandbox is yet to start.
fn actor_request() -> Result<EnsureHostRequest> {
    Ok(EnsureHostRequest {
        image_ref: format!("registry/runtime@sha256:{}", "a".repeat(64)),
        ..request()?
    })
}

/// The assignment of a sandbox that started with its project's secrets.
struct AssignsNoSecrets;
#[async_trait]
impl HostAssignment for AssignsNoSecrets {
    async fn assign(
        &self,
        spare: &SpareHandle,
        environment: HashMap<String, String>,
        secrets: CustomerSecrets,
        operation: Option<assignment::InitialOperation>,
    ) -> Result<ActorHostHandle> {
        assert!(secrets.is_empty(), "the sandbox already holds its secrets");
        let assigned = Assign.assign(spare, environment, customer_secrets(), operation);
        assigned.await
    }
}

#[tokio::test]
async fn a_sandbox_that_starts_for_its_actor_starts_with_its_secrets_and_is_assigned_none()
-> Result<()> {
    let cluster = Arc::new(ActorCluster::default());
    let secrets = Arc::new(Secrets::default());
    let provider = RemoteSandboxProvider {
        prestarts: Default::default(),
        secret_fetches: Default::default(),
        name: "firecracker",
        cluster: cluster.clone(),
        secrets: secrets.clone(),
        assignment: Arc::new(AssignsNoSecrets),
    };
    let mut request = actor_request()?;
    request.spare = None;
    let name = actor_sandbox_name(&request.session_id);

    provider.prefetch_secrets(&name, "project", &request.secret_refs)?;
    provider.prestart(spare_request(&request));
    provider.ensure_host(&request).await?;

    assert_eq!(*cluster.started_with.lock().unwrap(), [customer_secrets()]);
    assert_eq!(secrets.resolved.load(Ordering::SeqCst), 1);

    request.session_id = uuid::Uuid::new_v4().to_string();
    provider.ensure_host(&request).await?;
    assert_eq!(cluster.started_with.lock().unwrap().len(), 2);
    Ok(())
}

#[tokio::test]
async fn a_sandbox_that_starts_for_its_actor_does_not_start_without_its_secrets() -> Result<()> {
    let cluster = Arc::new(ActorCluster::default());
    let provider = RemoteSandboxProvider {
        prestarts: Default::default(),
        secret_fetches: Default::default(),
        name: "firecracker",
        cluster: cluster.clone(),
        secrets: Arc::new(UnavailableSecrets),
        assignment: Arc::new(NoAssignment),
    };
    let mut request = actor_request()?;
    request.spare = None;

    let error = provider.ensure_host(&request).await.unwrap_err();

    assert_eq!(error.to_string(), "secret unavailable");
    assert!(cluster.started_with.lock().unwrap().is_empty());
    Ok(())
}

#[test]
fn the_assignment_request_carries_secrets_apart_from_the_environment() -> Result<()> {
    let request = assignment::AssignmentRequest {
        environment: HashMap::from([("DURABLE_ACTORS_HOST_ID".into(), "host".into())]),
        secrets: customer_secrets(),
        operation: None,
    };
    let sent = serde_json::to_value(&request)?;
    assert_eq!(sent["secrets"]["CUSTOMER_SECRET"], "assigned-secret");
    assert!(!sent["environment"].to_string().contains("assigned-secret"));
    let shown = format!("{request:?}");
    assert!(shown.contains("CUSTOMER_SECRET"));
    assert!(!shown.contains("assigned-secret"));
    Ok(())
}
