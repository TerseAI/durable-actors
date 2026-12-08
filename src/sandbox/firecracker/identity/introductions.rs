//! Meets an agent over TLS: learns the certificate it presents, then asks for its identity over a
//! connection that accepts only that certificate.

use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result};
use async_trait::async_trait;
use tokio::net::TcpStream;
use tokio_rustls::{
    TlsConnector,
    rustls::{
        self, ClientConfig, DigitallySignedStruct, SignatureScheme,
        client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
        crypto::{CryptoProvider, aws_lc_rs},
        pki_types::{CertificateDer, ServerName, UnixTime},
    },
};

use super::{IDENTITY_PATH, IdentityProof, Introductions, Pinned};
use crate::{control_plane::ActorJwtIssuer, sandbox::firecracker::agents::Agent};

const MEETING_TIMEOUT: Duration = Duration::from_secs(3);
const PROOF_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) struct TlsIntroductions {
    port: u16,
    /// Signs the ticket the request for an agent's identity carries.
    issuer: ActorJwtIssuer,
}

impl TlsIntroductions {
    pub fn new(port: u16, issuer: ActorJwtIssuer) -> Self {
        Self { port, issuer }
    }
}

#[async_trait]
impl Introductions for TlsIntroductions {
    async fn meet(&self, agent: &Agent) -> Result<Pinned> {
        let address = SocketAddr::new(agent.address.parse()?, self.port);
        let certificate = tokio::time::timeout(MEETING_TIMEOUT, presented(address, &agent.node))
            .await
            .context("the agent did not present a certificate in time")??;
        Pinned::trusting(&certificate, &agent.node, address)
    }

    async fn proof(&self, pinned: &Pinned) -> Result<String> {
        let proof: IdentityProof = pinned
            .request(
                &self.issuer,
                reqwest::Method::GET,
                IDENTITY_PATH,
                Vec::new(),
            )?
            .timeout(PROOF_TIMEOUT)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Ok(proof.token)
    }
}

/// The certificate the server at `address` presents. The handshake is given up once the
/// certificate is seen, so no connection is ever open to a server whose certificate is not the
/// one trusted: the connection that follows accepts only this certificate.
async fn presented(address: SocketAddr, node: &str) -> Result<CertificateDer<'static>> {
    let noted = Arc::new(Noted::new());
    let config = ClientConfig::builder_with_provider(noted.provider.clone())
        .with_safe_default_protocol_versions()?
        .dangerous()
        .with_custom_certificate_verifier(noted.clone())
        .with_no_client_auth();
    let stream = TcpStream::connect(address).await?;
    let name = ServerName::try_from(node.to_owned())?;
    let _ = TlsConnector::from(Arc::new(config))
        .connect(name, stream)
        .await;
    let certificate = noted.certificate.lock().unwrap().take();
    certificate.context("the agent presented no certificate")
}

/// Notes the certificate a server presents and refuses it.
#[derive(Debug)]
struct Noted {
    provider: Arc<CryptoProvider>,
    certificate: Mutex<Option<CertificateDer<'static>>>,
}

impl Noted {
    fn new() -> Self {
        Self {
            provider: Arc::new(aws_lc_rs::default_provider()),
            certificate: Mutex::default(),
        }
    }
}

impl ServerCertVerifier for Noted {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        *self.certificate.lock().unwrap() = Some(end_entity.clone().into_owned());
        Err(not_trusted())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _certificate: &CertificateDer<'_>,
        _signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Err(not_trusted())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _certificate: &CertificateDer<'_>,
        _signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Err(not_trusted())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

fn not_trusted() -> rustls::Error {
    rustls::Error::General("the certificate is noted, not trusted".into())
}
