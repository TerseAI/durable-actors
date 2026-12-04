use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

use bytes::Bytes;
use futures_util::SinkExt;
use tokio::task::JoinHandle;
use yawc::{Frame, HttpWebSocket as WebSocket, WebSocketError, frame::OpCode};

use super::{OutboundMessage, SocketReceiver, SocketRegistry, socket_channel};
use crate::actor::{
    ActorKey, ActorSocketConnection, ActorSocketEffect, ActorSocketEvent, ActorSocketInvocation,
    ActorSocketMessage, validate_socket_effects,
};
use crate::control_plane::socket_ticket::SocketTicket;
use crate::platform_events::sockets::{SocketClose, SocketEvent};
use anyhow::{Result, ensure};
use async_trait::async_trait;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

#[async_trait]
pub(crate) trait SocketDispatcher: Send + Sync {
    fn ensure_authority(&self) -> Result<()>;
    async fn dispatch(
        &self,
        ticket: &SocketTicket,
        invocation: ActorSocketInvocation,
    ) -> Result<Vec<ActorSocketEffect>>;
    async fn deliver(
        &self,
        registry: &SocketRegistry,
        actor: &ActorKey,
        effects: Vec<ActorSocketEffect>,
    ) -> Result<()> {
        registry.apply(actor, effects).await;
        Ok(())
    }
    fn notify(&self, _ticket: &SocketTicket, _event: &ActorSocketEvent) {}
}

#[derive(Clone)]
pub(crate) struct SocketServerState {
    pub registry: SocketRegistry,
    pub dispatcher: Arc<dyn SocketDispatcher>,
    pub events: Arc<dyn crate::platform_events::PlatformEvents<SocketEvent>>,
    pub stop: CancellationToken,
}

struct Closed {
    code: u16,
    reason: String,
    received: bool,
}

impl Closed {
    fn new(code: u16, reason: impl Into<String>) -> Self {
        Self {
            code,
            reason: reason.into(),
            received: false,
        }
    }
}

pub(crate) async fn run(mut socket: WebSocket, state: SocketServerState, ticket: SocketTicket) {
    let connection = ActorSocketConnection {
        id: uuid::Uuid::new_v4().to_string(),
        metadata: ticket.metadata.clone(),
        tags: vec![],
    };
    let (sender, receiver) = socket_channel();
    if !state
        .registry
        .insert(&ticket.actor, connection.clone(), sender)
        .await
    {
        close(
            &mut socket,
            &Closed::new(1013, "actor connection limit reached"),
        )
        .await;
        return;
    }
    state.events.record(SocketEvent::Opened {
        actor: ticket.actor.clone(),
        connection_id: connection.id.clone(),
        metadata: connection.metadata.clone(),
        at_ms: now_ms(),
    });
    let mut session = Session {
        state,
        ticket,
        connection,
        outbound: receiver,
        pending: VecDeque::new(),
        handler: None,
        traffic: Traffic::default(),
        opened: Instant::now(),
    };
    session.start(ActorSocketEvent::Connect {
        connection: session.connection.clone(),
    });
    let closed = session
        .run(&mut socket)
        .await
        .unwrap_or_else(|closed| closed);
    let was_clean = close(&mut socket, &closed).await;
    session.disconnect(closed, was_clean).await;
}

struct Session {
    state: SocketServerState,
    ticket: SocketTicket,
    connection: ActorSocketConnection,
    outbound: SocketReceiver,
    pending: VecDeque<ActorSocketMessage>,
    handler: Option<JoinHandle<bool>>,
    traffic: Traffic,
    opened: Instant,
}

/// Text messages and their bytes, in each direction.
#[derive(Default)]
struct Traffic {
    messages_in: u64,
    messages_out: u64,
    bytes_in: u64,
    bytes_out: u64,
}

impl Session {
    async fn run(&mut self, socket: &mut WebSocket) -> Result<Closed, Closed> {
        loop {
            tokio::select! {
                biased;
                _ = self.state.stop.cancelled() => return Err(Closed::new(1012, "socket gateway stopping")),
                result = async { self.handler.as_mut().unwrap().await }, if self.handler.is_some() => {
                    self.handler.take();
                    if !result.unwrap_or(false) { return Err(Closed::new(4400, "actor socket handler failed")); }
                    if let Some(message) = self.pending.pop_front() {
                        self.start_message(message);
                    }
                }
                inbound = socket.next_frame() => self.receive(socket, inbound).await?,
                outbound = self.outbound.recv() => self.send_outbound(socket, outbound.ok_or_else(|| Closed::new(1006, "socket closed"))?).await?,
            }
        }
    }

    async fn receive(
        &mut self,
        socket: &mut WebSocket,
        inbound: Result<Frame, WebSocketError>,
    ) -> Result<(), Closed> {
        let frame = match inbound {
            Ok(frame) => frame,
            Err(WebSocketError::FrameTooLarge) => {
                // yawc has already queued its own 1009 close frame.
                return Err(Closed {
                    received: true,
                    ..Closed::new(1009, "message exceeds 32 MiB")
                });
            }
            Err(_) => return Err(Closed::new(1006, "transport closed")),
        };
        match frame.opcode() {
            OpCode::Text => self.receive_text(socket, frame.as_str()).await,
            OpCode::Close => Err(Closed {
                code: frame.close_code().map_or(1005, u16::from),
                reason: frame
                    .close_reason()
                    .ok()
                    .flatten()
                    .unwrap_or_default()
                    .to_owned(),
                received: true,
            }),
            OpCode::Binary => Err(Closed::new(4400, "socket messages must be JSON text")),
            _ => Ok(()),
        }
    }

    async fn receive_text(&mut self, socket: &mut WebSocket, text: &str) -> Result<(), Closed> {
        self.traffic.messages_in += 1;
        self.traffic.bytes_in += text.len() as u64;
        if let Some(response) = self
            .state
            .registry
            .auto_response(&self.ticket.actor, text)
            .await
        {
            return self.send_text(socket, Bytes::from(response)).await;
        }
        self.enqueue(ActorSocketMessage::Text {
            data: text.to_owned(),
        })
    }

    fn enqueue(&mut self, message: ActorSocketMessage) -> Result<(), Closed> {
        if self.handler.is_none() {
            self.start_message(message);
        } else {
            self.pending.push_back(message);
        }
        Ok(())
    }

    fn start_message(&mut self, message: ActorSocketMessage) {
        self.start(ActorSocketEvent::Message {
            connection_id: self.connection.id.clone(),
            message,
        });
    }

    fn start(&mut self, event: ActorSocketEvent) {
        let state = self.state.clone();
        let ticket = self.ticket.clone();
        self.handler = Some(tokio::spawn(async move {
            dispatch(&state, &ticket, event).await.is_ok()
        }));
    }

    async fn send_outbound(
        &mut self,
        socket: &mut WebSocket,
        outbound: OutboundMessage,
    ) -> Result<(), Closed> {
        match outbound {
            OutboundMessage::Text(text) => self.send_text(socket, text).await,
            OutboundMessage::Close { code, reason } => Err(Closed::new(code, reason)),
        }
    }

    async fn send_text(&mut self, socket: &mut WebSocket, text: Bytes) -> Result<(), Closed> {
        self.traffic.messages_out += 1;
        self.traffic.bytes_out += text.len() as u64;
        self.state
            .dispatcher
            .ensure_authority()
            .map_err(|_| Closed::new(1012, "socket gateway lost its subscription"))?;
        tokio::select! {
            biased;
            _ = self.state.stop.cancelled() => Err(Closed::new(1012, "socket gateway stopping")),
            result = socket.send(Frame::text(text)) => result.map_err(|_| Closed::new(1006, "transport closed")),
        }
    }

    async fn disconnect(mut self, closed: Closed, was_clean: bool) {
        self.pending.clear();
        let connection = self
            .state
            .registry
            .remove(&self.ticket.actor, &self.connection.id)
            .await
            .unwrap_or(self.connection.clone());
        self.state.events.record(SocketEvent::Closed {
            actor: self.ticket.actor.clone(),
            connection_id: connection.id.clone(),
            close: SocketClose {
                code: closed.code,
                reason: closed.reason.clone(),
                clean: was_clean,
                messages_in: self.traffic.messages_in,
                messages_out: self.traffic.messages_out,
                bytes_in: self.traffic.bytes_in,
                bytes_out: self.traffic.bytes_out,
                duration_ms: self.opened.elapsed().as_millis() as u64,
            },
            at_ms: now_ms(),
        });
        if let Some(handler) = self.handler.take() {
            let _ = tokio::time::timeout(Duration::from_secs(5), handler).await;
        }
        let event = ActorSocketEvent::Disconnect {
            connection,
            code: closed.code,
            reason: closed.reason,
            was_clean,
        };
        let _ = tokio::time::timeout(
            Duration::from_secs(5),
            dispatch(&self.state, &self.ticket, event),
        )
        .await;
    }
}

fn now_ms() -> u64 {
    use crate::clock::{Clock, SystemClock};
    SystemClock.now_ms().unwrap_or_default()
}

async fn close(socket: &mut WebSocket, closed: &Closed) -> bool {
    if closed.code == 1006 {
        return false;
    }
    tokio::time::timeout(Duration::from_secs(1), async {
        if closed.received {
            // yawc queues its close reply and sends it on the next read, which then ends.
            return matches!(
                socket.next_frame().await,
                Err(WebSocketError::ConnectionClosed)
            );
        }
        if socket
            .send(Frame::close(closed.code.into(), &closed.reason))
            .await
            .is_err()
        {
            return false;
        }
        while let Ok(frame) = socket.next_frame().await {
            if frame.opcode() == OpCode::Close {
                return socket.flush().await.is_ok();
            }
        }
        false
    })
    .await
    .unwrap_or(false)
}

async fn dispatch(
    state: &SocketServerState,
    ticket: &SocketTicket,
    event: ActorSocketEvent,
) -> Result<()> {
    ensure!(!state.stop.is_cancelled(), "socket gateway stopping");
    state.dispatcher.ensure_authority()?;
    let (event, connections) = state.registry.prepare_event(&ticket.actor, event).await;
    let invocation = ActorSocketInvocation {
        request_id: uuid::Uuid::new_v4().to_string(),
        actor: ticket.actor.clone(),
        event: event.clone(),
        connections,
    };
    let effects = state.dispatcher.dispatch(ticket, invocation).await?;
    state.dispatcher.ensure_authority()?;
    validate_socket_effects(&effects)?;
    if let ActorSocketEvent::Connect { connection } = &event {
        let rejected = effects.iter().any(|effect| {
            matches!(effect,
            ActorSocketEffect::Close { connection_id, .. }
                | ActorSocketEffect::Reject { connection_id, .. } if connection_id == &connection.id)
        });
        if !rejected {
            state.registry.activate(&ticket.actor, &connection.id).await;
        }
    }
    if !effects.is_empty() {
        state
            .dispatcher
            .deliver(&state.registry, &ticket.actor, effects)
            .await?;
    }
    state.dispatcher.notify(ticket, &event);
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/unit/sockets/browser.rs"]
mod tests;
