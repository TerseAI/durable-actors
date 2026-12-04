use anyhow::{Result, ensure};
use axum::{
    Router,
    body::Body,
    extract::{Query, State},
    http::StatusCode,
    response::Response,
    routing::get,
};
use futures_util::SinkExt;
use serde::Deserialize;
use std::sync::Arc;

use super::{
    issuer::ActorJwtIssuer, service::ControlPlaneService, socket_gateway::SocketGateway,
    socket_ticket::SocketTicketVerifier,
};
use crate::{
    control_plane::socket_gateway::GatewaySocketDispatcher,
    sockets::{
        browser::{SocketDispatcher, SocketServerState, run},
        socket_options,
    },
};

/// Where a gateway sends its sockets' events: to actor hosts, or through the control plane.
pub(super) trait SocketBackend: Send + Sync {
    fn dispatcher(&self, sockets: Arc<SocketGateway>, generation: u64)
    -> Arc<dyn SocketDispatcher>;
}

impl SocketBackend for ControlPlaneService {
    fn dispatcher(
        &self,
        sockets: Arc<SocketGateway>,
        generation: u64,
    ) -> Arc<dyn SocketDispatcher> {
        Arc::new(GatewaySocketDispatcher {
            gateway: sockets,
            service: self.clone(),
            generation,
        })
    }
}

#[derive(Clone)]
pub(super) struct Gateway {
    pub origin: String,
    sockets: SocketTicketVerifier,
    pub(super) connections: Arc<SocketGateway>,
}

impl Gateway {
    pub(super) fn new(
        issuer: &ActorJwtIssuer,
        origin: String,
        connections: Arc<SocketGateway>,
    ) -> Result<Self> {
        Ok(Self {
            origin,
            connections,
            sockets: issuer.socket_verifier()?,
        })
    }

    pub fn router(self, backend: Arc<dyn SocketBackend>) -> Router {
        Router::new()
            .route("/v1/socket", get(connect))
            .with_state((self, backend))
    }
}

pub(super) fn backend_origin(route: &str) -> Result<reqwest::Url> {
    let url = reqwest::Url::parse(route)?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host_str().is_some()
            && url.path() == "/"
            && url.query().is_none()
            && url.fragment().is_none()
            && url.username().is_empty()
            && url.password().is_none(),
        "invalid host origin"
    );
    Ok(url)
}

#[derive(Deserialize)]
struct SocketQuery {
    key: Option<String>,
}

async fn connect(
    State((gateway, backend)): State<(Gateway, Arc<dyn SocketBackend>)>,
    Query(query): Query<SocketQuery>,
    upgrade: yawc::IncomingUpgrade,
) -> Result<Response, StatusCode> {
    let key = query.key.ok_or(StatusCode::UNAUTHORIZED)?;
    let ticket = gateway
        .sockets
        .verify(&key)
        .map_err(|_| StatusCode::UNAUTHORIZED)?;
    let connections = gateway.connections.clone();
    if !connections.accepts_sockets {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    let generation = connections
        .generation()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let state = SocketServerState {
        registry: connections.registry.clone(),
        dispatcher: backend.dispatcher(connections.clone(), generation),
        events: connections.events.clone(),
        stop: connections.stop.clone(),
    };
    let (response, socket) = upgrade
        .upgrade(socket_options())
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    tokio::spawn(async move {
        let Ok(mut socket) = socket.await else {
            return;
        };
        let actor = ticket.actor.clone();
        if connections.bus.watch(&actor).await.is_err() {
            let _ = socket
                .send(yawc::Frame::close(
                    1013.into(),
                    "socket gateway unavailable",
                ))
                .await;
            return;
        }
        run(socket, state, ticket).await;
        connections.bus.unwatch(&actor).await;
    });
    Ok(response.map(Body::new))
}

#[cfg(test)]
#[path = "../../tests/unit/control_plane/gateway.rs"]
mod tests;
