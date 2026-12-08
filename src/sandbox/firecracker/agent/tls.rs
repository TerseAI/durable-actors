//! The agent serves over TLS with a key and a self-signed certificate it makes as it starts,
//! naming its node. Neither is stored: an agent that restarts makes new ones, and the control
//! plane has it prove the new certificate before using it.

use std::{io, net::SocketAddr, sync::Arc, time::Duration};

use anyhow::Result;
use axum::{
    extract::connect_info::Connected,
    serve::{IncomingStream, Listener},
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc,
};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{ServerConfig, crypto::aws_lc_rs, pki_types::PrivateKeyDer},
    server::TlsStream,
};

use crate::control_plane::agent_ticket;

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const HANDSHAKES_WAITING: usize = 64;

pub(super) struct ServerIdentity {
    config: Arc<ServerConfig>,
    /// The certificate's SHA-256, which the control plane's tickets name.
    pub certificate: String,
}

impl ServerIdentity {
    pub fn generate(node: &str) -> Result<Self> {
        let generated = rcgen::generate_simple_self_signed([node.to_owned()])?;
        let certificate = generated.cert.der().clone();
        let key = PrivateKeyDer::try_from(generated.signing_key.serialize_der())
            .map_err(anyhow::Error::msg)?;
        let mut config =
            ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
                .with_safe_default_protocol_versions()?
                .with_no_client_auth()
                .with_single_cert(vec![certificate.clone()], key)?;
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        Ok(Self {
            config: Arc::new(config),
            certificate: agent_ticket::sha256(&certificate),
        })
    }

    /// Serves `listener`'s connections over TLS with this identity.
    pub fn listen(&self, listener: TcpListener) -> io::Result<TlsListener> {
        let address = listener.local_addr()?;
        let (handshaken, accepted) = mpsc::channel(HANDSHAKES_WAITING);
        let acceptor = TlsAcceptor::from(self.config.clone());
        tokio::spawn(accept(listener, acceptor, handshaken));
        Ok(TlsListener { address, accepted })
    }
}

/// Connections whose TLS handshake is done. Each handshake runs on its own task, so a client that
/// stalls in one holds up no other connection.
pub(super) struct TlsListener {
    address: SocketAddr,
    accepted: mpsc::Receiver<Accepted>,
}

type Accepted = (TlsStream<TcpStream>, SocketAddr);

impl Listener for TlsListener {
    type Io = TlsStream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> Accepted {
        match self.accepted.recv().await {
            Some(accepted) => accepted,
            None => std::future::pending().await,
        }
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        Ok(self.address)
    }
}

async fn accept(listener: TcpListener, acceptor: TlsAcceptor, handshaken: mpsc::Sender<Accepted>) {
    loop {
        let accepted = tokio::select! {
            () = handshaken.closed() => return,
            accepted = listener.accept() => accepted,
        };
        match accepted {
            Ok((stream, peer)) => {
                tokio::spawn(handshake(
                    stream,
                    peer,
                    acceptor.clone(),
                    handshaken.clone(),
                ));
            }
            // Out of file descriptors, most likely: accepting again at once would spin.
            Err(_) => tokio::time::sleep(Duration::from_secs(1)).await,
        }
    }
}

async fn handshake(
    stream: TcpStream,
    peer: SocketAddr,
    acceptor: TlsAcceptor,
    handshaken: mpsc::Sender<Accepted>,
) {
    let _ = stream.set_nodelay(true);
    if let Ok(Ok(stream)) = tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
        let _ = handshaken.send((stream, peer)).await;
    }
}

/// The address a request came from, for the agent's log of refused requests.
#[derive(Clone, Copy)]
pub(super) struct Peer(pub SocketAddr);

impl Connected<IncomingStream<'_, TlsListener>> for Peer {
    fn connect_info(stream: IncomingStream<'_, TlsListener>) -> Self {
        Self(*stream.remote_addr())
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/tls.rs"]
mod tests;
