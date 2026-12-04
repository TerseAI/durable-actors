use axum::{body::Body, http::Request};
use tower::ServiceExt;

use super::*;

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
