use std::sync::Mutex;

use axum::{
    body::Body,
    http::{Request, header},
};
use tower::ServiceExt;

use super::*;
use crate::control_plane::{admin::LocalAdminRegistry, service::tests::test_issuer};

#[derive(Default)]
struct Written(Mutex<Vec<(String, Option<CustomerSecrets>)>>);

#[async_trait::async_trait]
impl SecretWriter for Written {
    async fn put(&self, project_id: &str, secrets: &CustomerSecrets) -> anyhow::Result<()> {
        let written = (project_id.to_owned(), Some(secrets.clone()));
        self.0.lock().unwrap().push(written);
        Ok(())
    }

    async fn delete(&self, project_id: &str) -> anyhow::Result<()> {
        self.0.lock().unwrap().push((project_id.to_owned(), None));
        Ok(())
    }
}

fn routes(written: &Arc<Written>) -> anyhow::Result<Router> {
    let registry = Arc::new(LocalAdminRegistry::default());
    let admin = AdminService::new(Some("api-key".into()), registry, test_issuer()?)?;
    Ok(router(admin, written.clone()))
}

fn put_request(authorization: &str, body: &str) -> Request<Body> {
    Request::put("/v1/projects/team-a/secrets")
        .header(header::AUTHORIZATION, authorization)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_owned()))
        .unwrap()
}

async fn reply(response: axum::response::Response) -> anyhow::Result<String> {
    let body = axum::body::to_bytes(response.into_body(), usize::MAX).await?;
    Ok(String::from_utf8(body.to_vec())?)
}

#[tokio::test]
async fn an_admin_writes_and_deletes_a_projects_secrets() -> anyhow::Result<()> {
    let written = Arc::new(Written::default());
    let routes = routes(&written)?;
    let put = put_request("Bearer api-key", r#"{"API_KEY":"value"}"#);
    assert_eq!(
        routes.clone().oneshot(put).await?.status(),
        StatusCode::NO_CONTENT
    );
    let delete = Request::delete("/v1/projects/team-a/secrets")
        .header(header::AUTHORIZATION, "Bearer api-key")
        .body(Body::empty())?;
    assert_eq!(
        routes.oneshot(delete).await?.status(),
        StatusCode::NO_CONTENT
    );
    let values: CustomerSecrets = serde_json::from_str(r#"{"API_KEY":"value"}"#)?;
    assert_eq!(
        *written.0.lock().unwrap(),
        [
            ("team-a".to_owned(), Some(values)),
            ("team-a".to_owned(), None)
        ]
    );
    Ok(())
}

#[tokio::test]
async fn secrets_are_refused_without_the_admin_credential() -> anyhow::Result<()> {
    let written = Arc::new(Written::default());
    let put = put_request("Bearer other", r#"{"API_KEY":"value"}"#);
    let response = routes(&written)?.oneshot(put).await?;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert!(written.0.lock().unwrap().is_empty());
    Ok(())
}

#[tokio::test]
async fn reserved_names_and_unreadable_bodies_are_refused_without_quoting_values()
-> anyhow::Result<()> {
    let written = Arc::new(Written::default());
    let routes = routes(&written)?;
    for body in [
        r#"{"DURABLE_ACTORS_HOST_TOKEN":"hunter2"}"#,
        r#"{"PATH":"hunter2"}"#,
        r#"{"API_KEY":["hunter2"]}"#,
    ] {
        let response = routes
            .clone()
            .oneshot(put_request("Bearer api-key", body))
            .await?;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(!reply(response).await?.contains("hunter2"));
    }
    assert!(written.0.lock().unwrap().is_empty());
    Ok(())
}
