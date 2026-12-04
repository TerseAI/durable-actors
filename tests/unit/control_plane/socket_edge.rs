use super::*;

#[test]
fn edge_config_needs_only_socket_settings() -> Result<()> {
    let config = SocketEdgeConfig::from_lookup(|name| match name {
        "DURABLE_ACTORS_CONTROL_PLANE_URL" => Some("http://actors.terse-control.svc:7100".into()),
        "DURABLE_ACTORS_REDIS_URL" => Some("redis://redis:6379".into()),
        "DURABLE_ACTORS_JWT_SIGNING_KEY" => Some("key".into()),
        _ => None,
    })?;
    assert_eq!(
        config.control_plane_url,
        "http://actors.terse-control.svc:7100/"
    );
    assert!(config.api_key.is_none());
    assert!(
        SocketEdgeConfig::from_lookup(|name| match name {
            "DURABLE_ACTORS_CONTROL_PLANE_URL" => Some("http://actors:7100".into()),
            "DURABLE_ACTORS_JWT_SIGNING_KEY" => Some("key".into()),
            _ => None,
        })
        .is_err(),
        "the edge needs Redis to receive effects"
    );
    Ok(())
}

#[tokio::test]
async fn edge_sends_events_to_the_control_plane_until_one_runs_them() -> Result<()> {
    use crate::actor::{ActorSocketConnection, ActorSocketEvent};
    use axum::{Json, http::HeaderMap, routing::post};
    use std::sync::atomic::{AtomicUsize, Ordering};
    let attempts = Arc::new(AtomicUsize::new(0));
    let seen = attempts.clone();
    let control_plane = Router::new().route(
        "/internal/socket-events",
        post(
            move |headers: HeaderMap, Json(event): Json<EdgeSocketEvent>| {
                let seen = seen.clone();
                async move {
                    assert_eq!(headers["authorization"], "Bearer secret");
                    assert_eq!(event.home_region.as_deref(), Some("north-america-west"));
                    if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                        return Json(SocketEventReply::NotExecuted);
                    }
                    Json(SocketEventReply::Completed {
                        effects: vec![ActorSocketEffect::Close {
                            connection_id: "c1".into(),
                            code: 4000,
                            reason: "done".into(),
                        }],
                    })
                }
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move { axum::serve(listener, control_plane).await });
    let sockets = SocketGateway::start(
        super::super::socket_bus::MemorySocketHub::default().join(16),
        true,
        tokio_util::sync::CancellationToken::new(),
        reqwest::Client::new(),
        Arc::new(NoPlatformEvents),
    )?;
    let dispatcher = EdgeSocketDispatcher {
        backend: ControlPlaneBackend {
            origin: String::new(),
            http: reqwest::Client::new(),
            url: format!("{url}/internal/socket-events"),
            api_key: Some("secret".into()),
        },
        sockets,
        generation: 0,
    };
    let actor = ActorKey {
        project_id: "project".into(),
        actor_name: "Room".into(),
        actor_id: "lobby".into(),
    };
    let connection = ActorSocketConnection {
        id: "c1".into(),
        metadata: serde_json::Value::Null,
        tags: vec![],
    };
    let effects = dispatcher
        .send(&EdgeSocketEvent {
            home_region: Some("north-america-west".into()),
            session: None,
            invocation: ActorSocketInvocation {
                request_id: "r1".into(),
                actor,
                event: ActorSocketEvent::Connect {
                    connection: connection.clone(),
                },
                connections: vec![connection],
            },
        })
        .await?;
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert!(matches!(
        &effects[..],
        [ActorSocketEffect::Close { code: 4000, .. }]
    ));
    Ok(())
}
