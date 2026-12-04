use super::*;
use axum::{Router, body::Body, routing::get};
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::{
    Message as ClientMessage, protocol::CloseFrame as ClientClose,
};

fn serve(
    upgrade: yawc::IncomingUpgrade,
    state: SocketServerState,
    ticket: SocketTicket,
) -> axum::response::Response {
    let (response, socket) = upgrade.upgrade(crate::sockets::socket_options()).unwrap();
    tokio::spawn(async move { run(socket.await.unwrap(), state, ticket.into(), None).await });
    response.map(Body::new)
}

struct Dispatcher(tokio::sync::mpsc::UnboundedSender<ActorSocketEvent>);

#[tokio::test]
async fn accepted_socket_outlives_its_ticket_without_waking_the_actor() -> Result<()> {
    let (events, mut received) = tokio::sync::mpsc::unbounded_channel();
    let recorded = Arc::new(RecordedEvents::default());
    let state = SocketServerState {
        registry: SocketRegistry::default(),
        dispatcher: Arc::new(Dispatcher(events)),
        events: recorded.clone(),
        stop: CancellationToken::new(),
    };
    let now = now_ms();
    let ticket = SocketTicket {
        iss: "issuer".into(),
        aud: "socket".into(),
        scope: "actor:socket".into(),
        iat: now / 1000,
        nbf: now / 1000,
        exp: (now + 1999) / 1000,
        actor: crate::actor::ActorKey {
            project_id: "test".into(),
            actor_name: "Room".into(),
            actor_id: "one".into(),
        },
        region: "us-west".into(),
        home_region: None,
        metadata: serde_json::json!({"user":"one"}),
        connect_by_ms: now + 1000,
    };
    ticket.validate(now)?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server_state = state.clone();
    let admitted = ticket.clone();
    let router = Router::new().route(
        "/",
        get(move |upgrade: yawc::IncomingUpgrade| {
            let state = server_state.clone();
            let ticket = admitted.clone();
            async move { serve(upgrade, state, ticket) }
        }),
    );
    let _server = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
        axum::serve(listener, router).await
    }));
    tokio::time::timeout(Duration::from_secs(5), async {
        let (mut socket, _) = tokio_tungstenite::connect_async(format!("ws://{address}/")).await?;
        assert_eq!(socket.next().await.transpose()?, Some(ClientMessage::Text("ready".into())));
        assert!(matches!(received.recv().await, Some(ActorSocketEvent::Connect { .. })));
        let connections = state.registry.connections_with_tag(&ticket.actor, None).await;
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert!(ticket.validate(now_ms()).is_err(), "expired tickets cannot open new connections");
        socket.send(ClientMessage::Ping("alive".into())).await?;
        assert_eq!(socket.next().await.transpose()?, Some(ClientMessage::Pong("alive".into())));
        assert!(received.try_recv().is_err(), "idle sockets must not deliver actor events");
        assert_eq!(state.registry.connections_with_tag(&ticket.actor, None).await, connections);
        state.registry.apply(&ticket.actor, vec![ActorSocketEffect::Send {
            connection_id: connections[0].id.clone(),
            message: ActorSocketMessage::Text { data: "still connected".into() },
        }]).await;
        assert_eq!(socket.next().await.transpose()?, Some(ClientMessage::Text("still connected".into())));
        state.stop.cancel();
        assert!(matches!(socket.next().await.transpose()?, Some(ClientMessage::Close(Some(frame))) if u16::from(frame.code) == 1012));
        while recorded.0.lock().unwrap().len() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        anyhow::Ok(())
    }).await??;
    let recorded = recorded.0.lock().unwrap();
    assert!(
        matches!(&recorded[0], SocketEvent::Opened { metadata, .. } if metadata == &serde_json::json!({"user":"one"}))
    );
    let SocketEvent::Closed { close, .. } = &recorded[1] else {
        panic!("expected a close")
    };
    assert_eq!(
        (close.code, close.messages_in, close.messages_out),
        (1012, 0, 2)
    );
    Ok(())
}

#[derive(Default)]
struct RecordedEvents(std::sync::Mutex<Vec<SocketEvent>>);

impl crate::platform_events::PlatformEvents<SocketEvent> for RecordedEvents {
    fn record(&self, event: SocketEvent) {
        self.0.lock().unwrap().push(event);
    }
}

#[async_trait]
impl SocketDispatcher for Dispatcher {
    fn ensure_authority(&self) -> Result<()> {
        Ok(())
    }

    async fn dispatch(
        &self,
        _: &SocketAdmission,
        invocation: ActorSocketInvocation,
    ) -> Result<Vec<ActorSocketEffect>> {
        self.0.send(invocation.event.clone())?;
        Ok(match invocation.event {
            ActorSocketEvent::Connect { connection } if connection.metadata == "reject" => vec![
                ActorSocketEffect::Broadcast {
                    message: ActorSocketMessage::Text {
                        data: "ready".into(),
                    },
                    except_connection_ids: vec![],
                    tags: vec![],
                    tag_match: Default::default(),
                },
                ActorSocketEffect::Reject {
                    connection_id: connection.id,
                    code: 4403,
                    reason: "denied".into(),
                },
            ],
            ActorSocketEvent::Connect { .. } => vec![ActorSocketEffect::Broadcast {
                message: ActorSocketMessage::Text {
                    data: "ready".into(),
                },
                except_connection_ids: vec![],
                tags: vec![],
                tag_match: Default::default(),
            }],
            ActorSocketEvent::Message { connection_id, .. } => vec![ActorSocketEffect::Close {
                connection_id,
                code: 4001,
                reason: "room finished".into(),
            }],
            ActorSocketEvent::Disconnect { .. } => vec![],
        })
    }
}

#[tokio::test]
async fn joining_broadcasts_and_close_handshakes_reach_the_actor() -> Result<()> {
    for (mode, code, reason, clean) in [
        ("client", 1001, "leaving", true),
        ("actor", 4001, "room finished", true),
        ("reject", 4403, "denied", true),
        ("drop", 1006, "transport closed", false),
    ] {
        let (events, mut received) = tokio::sync::mpsc::unbounded_channel();
        let state = SocketServerState {
            registry: SocketRegistry::default(),
            dispatcher: Arc::new(Dispatcher(events)),
            events: Arc::new(crate::platform_events::NoPlatformEvents),
            stop: CancellationToken::new(),
        };
        let ticket = SocketTicket {
            iss: "issuer".into(),
            aud: "socket".into(),
            scope: "actor:socket".into(),
            iat: 0,
            nbf: 0,
            exp: i64::MAX,
            actor: crate::actor::ActorKey {
                project_id: "test".into(),
                actor_name: "Room".into(),
                actor_id: "one".into(),
            },
            region: "us-west".into(),
            home_region: None,
            metadata: serde_json::json!(mode),
            connect_by_ms: i64::MAX,
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let router = Router::new().route(
            "/",
            get(move |upgrade: yawc::IncomingUpgrade| {
                let state = state.clone();
                let ticket = ticket.clone();
                async move { serve(upgrade, state, ticket) }
            }),
        );
        let server = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
            axum::serve(listener, router).await
        }));
        tokio::time::timeout(Duration::from_secs(3), async {
            let (mut socket, _) = tokio_tungstenite::connect_async(format!("ws://{address}/")).await?;
            if mode != "reject" {
                assert_eq!(socket.next().await.transpose()?, Some(ClientMessage::Text("ready".into())));
            }
            match mode {
                "client" => socket.send(ClientMessage::Close(Some(ClientClose { code: code.into(), reason: reason.into() }))).await?,
                "actor" => socket.send(ClientMessage::Text("close".into())).await?,
                _ => {},
            }
            if clean {
                assert!(matches!(socket.next().await.transpose()?, Some(ClientMessage::Close(Some(frame))) if u16::from(frame.code) == code && frame.reason == reason));
                let _ = socket.flush().await;
            }
            drop(socket);
            loop {
                if let Some(ActorSocketEvent::Disconnect { code: actual, reason: why, was_clean, .. }) = received.recv().await {
                    assert_eq!((actual, why.as_str(), was_clean), (code, reason, clean), "{mode}");
                    break;
                }
            }
            anyhow::Ok(())
        }).await??;
        drop(server);
    }
    Ok(())
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

#[tokio::test]
async fn sockets_accept_32_mib_and_close_oversize_with_1009() -> Result<()> {
    let (events, _received) = tokio::sync::mpsc::unbounded_channel();
    let state = SocketServerState {
        registry: SocketRegistry::default(),
        dispatcher: Arc::new(Dispatcher(events)),
        events: Arc::new(crate::platform_events::NoPlatformEvents),
        stop: CancellationToken::new(),
    };
    let now = now_ms();
    let ticket = SocketTicket {
        iss: "issuer".into(),
        aud: "socket".into(),
        scope: "actor:socket".into(),
        iat: now / 1000,
        nbf: now / 1000,
        exp: (now + 60_000) / 1000,
        actor: crate::actor::ActorKey {
            project_id: "test".into(),
            actor_name: "Room".into(),
            actor_id: "one".into(),
        },
        region: "us-west".into(),
        home_region: None,
        metadata: serde_json::json!({}),
        connect_by_ms: now + 60_000,
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let router = Router::new().route(
        "/",
        get(move |upgrade: yawc::IncomingUpgrade| {
            let state = state.clone();
            let ticket = ticket.clone();
            async move { serve(upgrade, state, ticket) }
        }),
    );
    let _server = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
        axum::serve(listener, router).await
    }));
    let unlimited = tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default()
        .max_frame_size(None)
        .max_message_size(None);
    tokio::time::timeout(Duration::from_secs(15), async {
        for (size, code) in [(32 * 1024 * 1024, 4001), (32 * 1024 * 1024 + 1, 1009)] {
            let (mut socket, _) = tokio_tungstenite::connect_async_with_config(
                format!("ws://{address}/"),
                Some(unlimited),
                false,
            )
            .await?;
            assert_eq!(
                socket.next().await.transpose()?,
                Some(ClientMessage::Text("ready".into()))
            );
            let _ = socket
                .send(ClientMessage::Text("x".repeat(size).into()))
                .await;
            // The test actor closes the socket with 4001 once a message reaches it.
            assert!(
                matches!(
                    socket.next().await.transpose()?,
                    Some(ClientMessage::Close(Some(frame))) if u16::from(frame.code) == code
                ),
                "{size} bytes"
            );
        }
        anyhow::Ok(())
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn large_messages_are_compressed_for_clients_that_offer_deflate() -> Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (events, _received) = tokio::sync::mpsc::unbounded_channel();
    let state = SocketServerState {
        registry: SocketRegistry::default(),
        dispatcher: Arc::new(Dispatcher(events)),
        events: Arc::new(crate::platform_events::NoPlatformEvents),
        stop: CancellationToken::new(),
    };
    let now = now_ms();
    let ticket = SocketTicket {
        iss: "issuer".into(),
        aud: "socket".into(),
        scope: "actor:socket".into(),
        iat: 0,
        nbf: 0,
        exp: i64::MAX,
        actor: crate::actor::ActorKey {
            project_id: "test".into(),
            actor_name: "Room".into(),
            actor_id: "deflate".into(),
        },
        region: "us-west".into(),
        home_region: None,
        metadata: serde_json::json!({}),
        connect_by_ms: now + 60_000,
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let (server_state, admitted) = (state.clone(), ticket.clone());
    let router = Router::new().route(
        "/",
        get(move |upgrade: yawc::IncomingUpgrade| {
            let (state, ticket) = (server_state.clone(), admitted.clone());
            async move { serve(upgrade, state, ticket) }
        }),
    );
    let _server = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
        axum::serve(listener, router).await
    }));
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut stream = tokio::net::TcpStream::connect(address).await?;
        stream
            .write_all(
                format!(
                    "GET / HTTP/1.1\r\nHost: {address}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
                     Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
                     Sec-WebSocket-Extensions: permessage-deflate\r\n\r\n"
                )
                .as_bytes(),
            )
            .await?;
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(stream.read_u8().await?);
        }
        let head = String::from_utf8(head)?.to_ascii_lowercase();
        assert!(head.starts_with("http/1.1 101") && head.contains("permessage-deflate"), "{head}");
        let (first, ready) = read_frame(&mut stream).await?;
        assert_eq!((first & 0x40, ready.as_slice()), (0, b"ready".as_slice()), "small messages stay uncompressed");
        let large = "frame ".repeat(200_000);
        state
            .registry
            .apply(
                &ticket.actor,
                vec![ActorSocketEffect::Broadcast {
                    message: ActorSocketMessage::Text { data: large.clone() },
                    except_connection_ids: vec![],
                    tags: vec![],
                    tag_match: Default::default(),
                }],
            )
            .await;
        let (first, payload) = read_frame(&mut stream).await?;
        assert_eq!(first, 0x80 | 0x40 | 0x1, "final compressed text frame");
        assert!(payload.len() < large.len() / 10, "{} compressed bytes", payload.len());
        anyhow::Ok(())
    })
    .await??;
    Ok(())
}

async fn read_frame(stream: &mut tokio::net::TcpStream) -> Result<(u8, Vec<u8>)> {
    use tokio::io::AsyncReadExt;
    let first = stream.read_u8().await?;
    let length = match stream.read_u8().await? & 0x7f {
        126 => u64::from(stream.read_u16().await?),
        127 => stream.read_u64().await?,
        short => u64::from(short),
    };
    let mut payload = vec![0; usize::try_from(length)?];
    stream.read_exact(&mut payload).await?;
    Ok((first, payload))
}
