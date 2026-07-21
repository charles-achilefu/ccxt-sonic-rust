use crate::{
    config::EndpointConfig,
    error::{ConnectError, FailureClass},
};
use rustls::{ClientConfig, RootCertStore};
use rustls_pki_types::ServerName;
use std::{pin::Pin, sync::Arc, time::Duration};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::time::Instant;
use tokio_rustls::TlsConnector;

pub trait IoStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T> IoStream for T where T: AsyncRead + AsyncWrite + Unpin + Send {}
pub type BoxedIo = Pin<Box<dyn IoStream>>;

#[derive(Debug, Clone)]
pub struct TlsClient {
    roots: RootCertStore,
}

impl Default for TlsClient {
    fn default() -> Self {
        Self {
            roots: RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned()),
        }
    }
}

impl TlsClient {
    pub async fn connect(
        &self,
        endpoint: &EndpointConfig,
        stream: TcpStream,
        timeout: Duration,
    ) -> Result<(BoxedIo, Duration), ConnectError> {
        if !endpoint.tls {
            return Ok((Box::pin(stream), Duration::ZERO));
        }

        let mut config = ClientConfig::builder()
            .with_root_certificates(self.roots.clone())
            .with_no_client_auth();
        config.alpn_protocols = endpoint
            .alpn
            .iter()
            .map(|protocol| protocol.as_bytes().to_vec())
            .collect();
        let connector = TlsConnector::from(Arc::new(config));
        let server_name =
            ServerName::try_from(endpoint.server_name().to_owned()).map_err(|error| {
                ConnectError::new(
                    FailureClass::Configuration,
                    format!(
                        "invalid TLS server name {}: {error}",
                        endpoint.server_name()
                    ),
                )
            })?;
        let started = Instant::now();
        let connected = tokio::time::timeout(timeout, connector.connect(server_name, stream))
            .await
            .map_err(|_| {
                ConnectError::new(
                    FailureClass::TlsHandshake,
                    format!("TLS handshake timed out for {}", endpoint.server_name()),
                )
            })?
            .map_err(|error| {
                let message = error.to_string();
                let lower = message.to_ascii_lowercase();
                let class = if lower.contains("certificate")
                    || lower.contains("certnotvalid")
                    || lower.contains("unknownissuer")
                    || lower.contains("not valid for name")
                {
                    FailureClass::TlsCertificate
                } else {
                    FailureClass::TlsHandshake
                };
                ConnectError::new(
                    class,
                    format!(
                        "TLS handshake failed for {}: {message}",
                        endpoint.server_name()
                    ),
                )
            })?;
        Ok((Box::pin(connected), started.elapsed()))
    }
}
