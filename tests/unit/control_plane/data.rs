use axum::{body::Body, http::Request};
use tower::ServiceExt;

use super::*;
use crate::{
    control_plane::{
        ActorJwtVerifier, ActorTokenPurpose,
        admin::LocalAdminRegistry,
        service::tests::{UnavailableProvisioner, test_issuer},
    },
    ownership::testing::TestOwnership,
    placement::ObjectPlacementStore,
};

fn counter() -> ActorKey {
    ActorKey {
        project_id: "default".into(),
        actor_name: "Counter".into(),
        actor_id: "never-created".into(),
    }
}

fn service(placements: &TestOwnership) -> anyhow::Result<ControlPlaneService> {
    let issuer = test_issuer()?;
    Ok(ControlPlaneService::new(
        placements.ownerships.clone(),
        ActorJwtVerifier::for_scope(
            issuer.verifier_keys_json()?,
            "issuer",
            "authority",
            ActorTokenPurpose::ControlPlane,
            Duration::from_secs(60),
        )?,
        Arc::new(LocalAdminRegistry::default()),
        issuer,
        Arc::new(UnavailableProvisioner),
    ))
}

#[tokio::test]
async fn an_unknown_actor_is_not_found_and_not_created() -> anyhow::Result<()> {
    let placements = TestOwnership::default();
    let router = local_router(service(&placements)?, None);
    let query = Request::get(
        "/v1/projects/default/observe/data/query?actorName=Counter&actorId=never-created&sql=select%201",
    )
    .body(Body::empty())?;
    let export = Request::post("/v1/projects/default/observe/data/export")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            r#"{"actorName":"Counter","actorId":"never-created"}"#,
        ))?;
    for request in [query, export] {
        let response = router.clone().oneshot(request).await?;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
    let owner = placements
        .ownerships
        .get_owner(&counter().storage_key())
        .await?;
    assert!(owner.is_none());
    Ok(())
}

#[tokio::test]
async fn an_activated_actor_exists() -> anyhow::Result<()> {
    let placements = TestOwnership::default();
    let service = service(&placements)?;
    assert!(!service.actor_exists(&counter()).await?);
    let lease = crate::host_leases::HostLease {
        id: crate::host::HostId::new("host-1"),
        session_id: "00000000-0000-4000-8000-000000000001".into(),
        route: "https://host.example.com".into(),
        expires_at_ms: u64::MAX,
    };
    placements.set_owner(&counter().storage_key(), lease, "us-central1")?;
    assert!(service.actor_exists(&counter()).await?);
    Ok(())
}

#[tokio::test]
async fn hosts_upload_locally_and_only_to_issued_names() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let exports = Exports::local(
        directory.path().into(),
        "http://127.0.0.1:7100".into(),
        "https://actors.example.com".into(),
    );
    let actor = ActorKey {
        project_id: "default".into(),
        actor_name: "Counter".into(),
        actor_id: "one".into(),
    };
    let (upload, download) = exports.links(&actor).await?;
    let name = upload.strip_prefix("http://127.0.0.1:7100").unwrap();
    assert_eq!(download, format!("https://actors.example.com{name}"));
    let router = local_export_router(Some(&exports));
    let put = |path: String| {
        router
            .clone()
            .oneshot(Request::put(path).body(Body::from("db")).unwrap())
    };
    let unissued = format!("/local-exports/{}.sqlite", uuid::Uuid::new_v4());
    assert_eq!(put(unissued).await?.status(), StatusCode::NOT_FOUND);
    assert_eq!(put(name.into()).await?.status(), StatusCode::OK);
    assert_eq!(put(name.into()).await?.status(), StatusCode::NOT_FOUND);
    Ok(())
}
