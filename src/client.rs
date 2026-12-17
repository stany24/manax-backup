//! The restoring machine's side of the library's `backup` protocol: HTTP/1.1 over TLS, the certificate trusted by its
//! fingerprint alone. One connection, and no retry: a restore that stops is run again and resumes.

use std::fmt::Display;
use std::future::{Future, poll_fn};
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, HttpBody, to_bytes};
use hyper::body::{Bytes, Incoming};
use hyper::client::conn::http1::{self, SendRequest};
use hyper::{Request, Response, StatusCode, header};
use hyper_util::rt::TokioIo;
use manax_library::backup::{
    INVENTORY, InventoryDto, PROTOCOL_VERSION, RESTORE, RestoreFileDto, SnapshotNameDto, VERSION_HEADER,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use tokio_rustls::rustls::crypto::{CryptoProvider, aws_lc_rs, verify_tls12_signature, verify_tls13_signature};
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use tokio_rustls::rustls::{CertificateError, ClientConfig, DigitallySignedStruct, Error as TlsError, SignatureScheme};

use crate::identity::hex;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// For an answer to start: listing what to restore hashes what was deleted.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(30 * 60);
/// Between two pieces of an answer.
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);
/// Some 250 bytes a file held.
const ANSWER_LIMIT: usize = 256 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("the backup server cannot be reached: {0}")]
    Unreachable(String),
    #[error("the certificate of the backup server does not have this fingerprint")]
    Fingerprint,
    #[error("the backup server refuses this key")]
    Key,
    #[error("the backup server speaks another protocol version")]
    Version,
    #[error("the backup server does not hold what is asked")]
    NotHeld,
    #[error("the backup server answered {0}")]
    Refused(StatusCode),
    #[error("unreadable answer of the backup server: {0}")]
    Answer(String),
    #[error("cannot write what is received: {0}")]
    Write(#[from] io::Error),
}

fn unreachable(error: impl Display) -> ClientError {
    ClientError::Unreachable(error.to_string())
}

fn unreadable(error: serde_json::Error) -> ClientError {
    ClientError::Answer(error.to_string())
}

#[derive(Debug)]
struct Fingerprint {
    expected: String,
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for Fingerprint {
    fn verify_server_cert(
        &self,
        certificate: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _name: &ServerName<'_>,
        _ocsp: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, TlsError> {
        if hex(&Sha256::digest(certificate)) == self.expected {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(TlsError::InvalidCertificate(
                CertificateError::ApplicationVerificationFailure,
            ))
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        let algorithms = &self.provider.signature_verification_algorithms;
        verify_tls12_signature(message, certificate, signature, algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        let algorithms = &self.provider.signature_verification_algorithms;
        verify_tls13_signature(message, certificate, signature, algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider.signature_verification_algorithms.supported_schemes()
    }
}

pub struct Client {
    sender: SendRequest<Body>,
    host: String,
    key: String,
}

impl Client {
    /// `address` is `host:port`; `fingerprint` is taken with or without colons, in either case.
    pub async fn connect(address: &str, key: &str, fingerprint: &str) -> Result<Self, ClientError> {
        let provider = Arc::new(aws_lc_rs::default_provider());
        let verifier = Fingerprint {
            expected: fingerprint.replace(':', "").to_ascii_lowercase(),
            provider: provider.clone(),
        };
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(unreachable)?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(verifier))
            .with_no_client_auth();
        let host = address.rsplit_once(':').map_or(address, |(host, _)| host);
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let name = ServerName::try_from(host.to_owned()).map_err(unreachable)?;
        let connected = async {
            let stream = TcpStream::connect(address).await.map_err(unreachable)?;
            let stream = TlsConnector::from(Arc::new(config))
                .connect(name, stream)
                .await
                .map_err(handshake_failure)?;
            http1::handshake(TokioIo::new(stream)).await.map_err(unreachable)
        };
        let (sender, connection) = within(CONNECT_TIMEOUT, connected).await??;
        tokio::spawn(async move {
            if let Err(error) = connection.await {
                tracing::debug!(%error, "connection ended");
            }
        });
        Ok(Self {
            sender,
            host: address.to_owned(),
            key: key.to_owned(),
        })
    }

    async fn get(&mut self, target: &str, offset: u64) -> Result<Response<Incoming>, ClientError> {
        let mut request = Request::get(target)
            .header(header::HOST, &self.host)
            .header(header::AUTHORIZATION, format!("Bearer {}", self.key))
            .header(VERSION_HEADER, PROTOCOL_VERSION);
        if offset > 0 {
            request = request.header(header::RANGE, format!("bytes={offset}-"));
        }
        let request = request.body(Body::empty()).map_err(unreachable)?;
        within(IDLE_TIMEOUT, self.sender.ready()).await?.map_err(unreachable)?;
        let response = within(ANSWER_TIMEOUT, self.sender.send_request(request))
            .await?
            .map_err(unreachable)?;
        match response.status() {
            StatusCode::OK | StatusCode::PARTIAL_CONTENT => Ok(response),
            StatusCode::UNAUTHORIZED => Err(ClientError::Key),
            StatusCode::UPGRADE_REQUIRED => Err(ClientError::Version),
            StatusCode::NOT_FOUND => Err(ClientError::NotHeld),
            status => Err(ClientError::Refused(status)),
        }
    }

    async fn answer(&mut self, target: &str) -> Result<Bytes, ClientError> {
        let body = Body::new(self.get(target, 0).await?.into_body());
        within(ANSWER_TIMEOUT, to_bytes(body, ANSWER_LIMIT))
            .await?
            .map_err(unreachable)
    }

    pub async fn inventory(&mut self) -> Result<InventoryDto, ClientError> {
        serde_json::from_slice(&self.answer(INVENTORY).await?).map_err(unreadable)
    }

    pub async fn files_at(&mut self, snapshot: &SnapshotNameDto) -> Result<Vec<RestoreFileDto>, ClientError> {
        let target = target(RESTORE, serde_json::to_value(snapshot))?;
        serde_json::from_slice(&self.answer(&target).await?).map_err(unreadable)
    }

    /// Writes the file into `into`, from `offset`.
    pub async fn download(
        &mut self,
        route: &str,
        query: serde_json::Result<Value>,
        offset: u64,
        into: &mut (impl AsyncWrite + Unpin),
    ) -> Result<(), ClientError> {
        let response = self.get(&target(route, query)?, offset).await?;
        if offset > 0 && response.status() != StatusCode::PARTIAL_CONTENT {
            return Err(ClientError::Answer("the range asked was ignored".to_owned()));
        }
        let mut body = response.into_body();
        while let Some(frame) = within(IDLE_TIMEOUT, poll_fn(|context| Pin::new(&mut body).poll_frame(context))).await?
        {
            if let Ok(data) = frame.map_err(unreachable)?.into_data() {
                into.write_all(&data).await?;
            }
        }
        Ok(())
    }
}

async fn within<T>(time: Duration, work: impl Future<Output = T>) -> Result<T, ClientError> {
    tokio::time::timeout(time, work)
        .await
        .map_err(|_| unreachable("no answer in time"))
}

fn handshake_failure(error: io::Error) -> ClientError {
    let tls = error.get_ref().and_then(|source| source.downcast_ref::<TlsError>());
    match tls {
        Some(TlsError::InvalidCertificate(CertificateError::ApplicationVerificationFailure)) => {
            ClientError::Fingerprint
        }
        _ => unreachable(error),
    }
}

/// `route` with the fields of the query, nulls left out.
fn target(route: &str, query: serde_json::Result<Value>) -> Result<String, ClientError> {
    let Value::Object(fields) = query.map_err(unreadable)? else {
        return Err(ClientError::Answer("the query is not an object".to_owned()));
    };
    let pairs: Vec<String> = fields
        .into_iter()
        .filter(|(_, value)| !value.is_null())
        .map(|(name, value)| {
            let value = value.as_str().map_or_else(|| value.to_string(), str::to_owned);
            format!("{name}={}", encode(&value))
        })
        .collect();
    Ok(format!("{route}?{}", pairs.join("&")))
}

fn encode(text: &str) -> String {
    text.bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => char::from(byte).to_string(),
            _ => format!("%{byte:02X}"),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use manax_library::backup::FileNameDto;

    use super::target;

    #[test]
    fn a_query_is_percent_encoded_and_leaves_nulls_out() {
        let name = FileNameDto {
            save_point: None,
            path: "a b/é&.cbz".into(),
        };
        let target = target("/files", serde_json::to_value(&name)).unwrap();
        assert_eq!(target, "/files?path=a%20b%2F%C3%A9%26.cbz");
    }
}
