//! A single broker connection: TCP/TLS transport, request framing, API
//! version negotiation and SASL authentication.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::ResponseError;
use kafka_protocol::messages::{
    ApiKey, ApiVersionsRequest, ApiVersionsResponse, RequestHeader, ResponseHeader,
    SaslAuthenticateRequest, SaslHandshakeRequest,
};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};

use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use super::auth::{Mechanism, SaslConfig, Tls};

/// Largest response frame accepted (fetches are capped well below this).
const MAX_FRAME: usize = 256 * 1024 * 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);

trait Transport: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Transport for T {}

/// Highest version kafko speaks for each API. Caps exist where a newer version
/// changes request semantics (e.g. Fetch v13+/Produce v13+ address topics by
/// ID) or where kafko does not need the newer fields.
fn client_max_version(key: i16) -> i16 {
    match ApiKey::try_from(key) {
        Ok(ApiKey::Produce) => 12,
        Ok(ApiKey::Fetch) => 12,
        Ok(ApiKey::ListOffsets) => 7,
        Ok(ApiKey::Metadata) => 12,
        Ok(ApiKey::OffsetCommit) => 8,
        Ok(ApiKey::OffsetFetch) => 7,
        Ok(ApiKey::FindCoordinator) => 3,
        Ok(ApiKey::JoinGroup) => 7,
        Ok(ApiKey::Heartbeat) => 4,
        Ok(ApiKey::LeaveGroup) => 4,
        Ok(ApiKey::SyncGroup) => 4,
        Ok(ApiKey::DescribeGroups) => 5,
        Ok(ApiKey::ListGroups) => 4,
        Ok(ApiKey::SaslHandshake) => 1,
        Ok(ApiKey::ApiVersions) => 3,
        Ok(ApiKey::CreateTopics) => 7,
        Ok(ApiKey::DeleteTopics) => 5,
        Ok(ApiKey::SaslAuthenticate) => 2,
        _ => i16::MAX,
    }
}

fn api_name(key: i16) -> String {
    ApiKey::try_from(key)
        .map(|k| format!("{k:?}"))
        .unwrap_or_else(|_| format!("api key {key}"))
}

/// Shared, cheap-to-clone dialing settings.
#[derive(Clone)]
pub struct Connector {
    client_id: StrBytes,
    tls: Option<Tls>,
    sasl: Option<Arc<SaslConfig>>,
}

impl Connector {
    pub fn new(client_id: &str, tls: Option<Tls>, sasl: Option<SaslConfig>) -> Self {
        Connector {
            client_id: StrBytes::from_string(client_id.to_string()),
            tls,
            sasl: sasl.map(Arc::new),
        }
    }

    /// Dials `addr` (host:port), negotiates API versions and authenticates.
    pub async fn connect(&self, addr: &str) -> Result<BrokerConn> {
        tokio::time::timeout(HANDSHAKE_TIMEOUT, self.connect_inner(addr))
            .await
            .map_err(|_| anyhow!("connect {addr}: timed out"))?
            .with_context(|| format!("connect {addr}"))
    }

    async fn connect_inner(&self, addr: &str) -> Result<BrokerConn> {
        let (host, port) = split_host_port(addr)?;
        let tcp = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect((host.as_str(), port)))
            .await
            .map_err(|_| anyhow!("dial timed out"))??;
        tcp.set_nodelay(true)?;

        let stream: Box<dyn Transport> = match &self.tls {
            None => Box::new(tcp),
            #[cfg(feature = "openssl-tls")]
            Some(Tls::OpenSsl(tls)) => {
                let ssl = tls.configure()?.into_ssl(&host)?;
                let mut stream = tokio_openssl::SslStream::new(ssl, tcp)?;
                std::pin::Pin::new(&mut stream)
                    .connect()
                    .await
                    .context("OpenSSL handshake")?;
                Box::new(stream)
            }
            Some(Tls::Rustls(cfg)) => {
                let tls = TlsConnector::from(cfg.clone());
                let name = ServerName::try_from(host.clone())
                    .map_err(|e| anyhow!("invalid TLS server name {host:?}: {e}"))?;
                Box::new(tls.connect(name, tcp).await.context("tls handshake")?)
            }
        };

        let mut conn = BrokerConn {
            stream,
            correlation: 0,
            client_id: self.client_id.clone(),
            versions: HashMap::new(),
            poisoned: false,
            renew_at: None,
        };
        conn.negotiate_versions().await?;
        if let Some(sasl) = &self.sasl {
            conn.authenticate(sasl, &host).await.context("sasl")?;
        }
        Ok(conn)
    }
}

/// Splits `host:port` or `[v6]:port`. A missing port defaults to 9092.
pub fn split_host_port(addr: &str) -> Result<(String, u16)> {
    let addr = addr.trim();
    if addr.is_empty() {
        bail!("empty broker address");
    }
    if let Some(rest) = addr.strip_prefix('[') {
        let (host, tail) = rest
            .split_once(']')
            .ok_or_else(|| anyhow!("invalid broker address {addr:?}"))?;
        let port = match tail.strip_prefix(':') {
            Some(p) => p
                .parse()
                .with_context(|| format!("invalid port in {addr:?}"))?,
            None if tail.is_empty() => 9092,
            None => bail!("invalid broker address {addr:?}"),
        };
        return Ok((host.to_string(), port));
    }
    match addr.rsplit_once(':') {
        Some((host, port)) if !host.contains(':') => Ok((
            host.to_string(),
            port.parse()
                .with_context(|| format!("invalid port in {addr:?}"))?,
        )),
        Some(_) => Ok((addr.to_string(), 9092)), // bare IPv6
        None => Ok((addr.to_string(), 9092)),
    }
}

pub struct BrokerConn {
    stream: Box<dyn Transport>,
    correlation: i32,
    client_id: StrBytes,
    versions: HashMap<i16, (i16, i16)>,
    /// Set while a request is in flight. A future cancelled mid-request
    /// leaves the stream unusable, and the client then redials.
    poisoned: bool,
    renew_at: Option<std::time::Instant>,
}

impl BrokerConn {
    pub fn is_poisoned(&self) -> bool {
        self.poisoned
            || self
                .renew_at
                .is_some_and(|t| std::time::Instant::now() >= t)
    }

    /// Picks the highest version both sides support for request type `R`.
    pub fn version<R: Request>(&self) -> Result<i16> {
        let (bmin, bmax) = *self
            .versions
            .get(&R::KEY)
            .ok_or_else(|| anyhow!("broker does not support {}", api_name(R::KEY)))?;
        let hi = R::VERSIONS.max.min(client_max_version(R::KEY)).min(bmax);
        let lo = R::VERSIONS.min.max(bmin);
        if hi < lo {
            bail!(
                "no common version for {} (broker {bmin}..{bmax}, kafko {}..{})",
                api_name(R::KEY),
                R::VERSIONS.min,
                R::VERSIONS.max.min(client_max_version(R::KEY))
            );
        }
        Ok(hi)
    }

    /// Sends `req` at `version` and waits for its response.
    pub async fn send<R: Request>(&mut self, req: &R, version: i16) -> Result<R::Response> {
        let corr = self.write_request(req, version).await?;
        self.read_response::<R>(corr, version).await
    }

    /// Sends a request the broker will not answer (Produce with acks=0).
    pub async fn send_oneway<R: Request>(&mut self, req: &R, version: i16) -> Result<()> {
        self.write_request(req, version).await?;
        self.poisoned = false;
        Ok(())
    }

    async fn write_request<R: Request>(&mut self, req: &R, version: i16) -> Result<i32> {
        if self.poisoned {
            bail!("connection is in an unknown state");
        }
        self.correlation = self.correlation.wrapping_add(1);
        let corr = self.correlation;
        let header = RequestHeader::default()
            .with_request_api_key(R::KEY)
            .with_request_api_version(version)
            .with_correlation_id(corr)
            .with_client_id(Some(self.client_id.clone()));

        let mut buf = BytesMut::with_capacity(64);
        buf.put_i32(0);
        header.encode(&mut buf, R::header_version(version))?;
        req.encode(&mut buf, version)
            .with_context(|| format!("encode {} v{version}", api_name(R::KEY)))?;
        let len = i32::try_from(buf.len() - 4).context("request too large")?;
        buf[..4].copy_from_slice(&len.to_be_bytes());

        self.poisoned = true;
        self.stream.write_all(&buf).await?;
        self.stream.flush().await?;
        Ok(corr)
    }

    async fn read_response<R: Request>(&mut self, corr: i32, version: i16) -> Result<R::Response> {
        let len = self.stream.read_i32().await?;
        let len = usize::try_from(len).map_err(|_| anyhow!("negative frame length"))?;
        if len > MAX_FRAME {
            bail!("response frame too large ({len} bytes)");
        }
        let mut body = vec![0u8; len];
        self.stream.read_exact(&mut body).await?;
        self.poisoned = false;

        let mut body = Bytes::from(body);
        let header = ResponseHeader::decode(&mut body, R::Response::header_version(version))?;
        if header.correlation_id != corr {
            self.poisoned = true;
            bail!(
                "correlation id mismatch (sent {corr}, got {})",
                header.correlation_id
            );
        }
        R::Response::decode(&mut body, version)
            .with_context(|| format!("decode {} v{version} response", api_name(R::KEY)))
    }

    async fn negotiate_versions(&mut self) -> Result<()> {
        let req = ApiVersionsRequest::default()
            .with_client_software_name(StrBytes::from_static_str("kafko-rs"))
            .with_client_software_version(StrBytes::from_static_str(env!("KAFKO_VERSION")));
        let resp: ApiVersionsResponse = match self.send(&req, 3).await {
            Ok(r) if r.error_code == 0 => r,
            Ok(_) | Err(_) if !self.poisoned => {
                // Old broker (or rejected software name): fall back to v0,
                // which every broker answers.
                let r = self.send(&ApiVersionsRequest::default(), 0).await?;
                if r.error_code != 0 {
                    bail!("api versions: {}", error_text(r.error_code));
                }
                r
            }
            Ok(r) => bail!("api versions: {}", error_text(r.error_code)),
            Err(e) => return Err(e.context("api versions")),
        };
        self.versions = resp
            .api_keys
            .iter()
            .map(|k| (k.api_key, (k.min_version, k.max_version)))
            .collect();
        Ok(())
    }

    async fn authenticate(&mut self, cfg: &SaslConfig, host: &str) -> Result<()> {
        let v = self.version::<SaslHandshakeRequest>()?;
        if v < 1 {
            bail!("broker only supports SASL handshake v0, which kafko does not implement");
        }
        let hs = self
            .send(
                &SaslHandshakeRequest::default()
                    .with_mechanism(StrBytes::from_static_str(cfg.mechanism.name())),
                v,
            )
            .await?;
        if hs.error_code != 0 {
            let offered: Vec<&str> = hs.mechanisms.iter().map(|m| m.as_str()).collect();
            if offered.is_empty() {
                bail!(
                    "{}: this listener does not accept SASL (wrong port, or SASL not enabled)",
                    error_text(hs.error_code)
                );
            }
            bail!(
                "{} (broker offers: {})",
                error_text(hs.error_code),
                offered.join(", ")
            );
        }

        let av = self.version::<SaslAuthenticateRequest>()?;
        let mut session = cfg.session(host).await?;
        let mut challenge: Option<Bytes> = None;
        for _ in 0..16 {
            // GSSAPI may block on a KDC. Keep that off the async worker.
            let next = if cfg.mechanism == Mechanism::Gssapi {
                let (returned, result) = tokio::task::spawn_blocking(move || {
                    let result = session.step(challenge.as_deref());
                    (session, result)
                })
                .await?;
                session = returned;
                result?
            } else {
                session.step(challenge.as_deref())?
            };
            let Some(msg) = next else { return Ok(()) };
            let resp = self
                .send(
                    &SaslAuthenticateRequest::default().with_auth_bytes(Bytes::from(msg)),
                    av,
                )
                .await?;
            if resp.error_code != 0 {
                let detail = resp
                    .error_message
                    .as_ref()
                    .map(|m| m.to_string())
                    .unwrap_or_else(|| error_text(resp.error_code));
                bail!("authentication failed: {detail}");
            }
            if resp.session_lifetime_ms > 0 {
                // Reconnect before the broker expires this authenticated session.
                let ms = resp.session_lifetime_ms as u64;
                self.renew_at =
                    std::time::Instant::now().checked_add(Duration::from_millis(ms - ms / 10));
            }
            challenge = Some(resp.auth_bytes);
        }
        bail!("too many SASL challenges")
    }
}

/// Human text for a Kafka error code.
pub fn error_text(code: i16) -> String {
    match ResponseError::try_from_code(code) {
        Some(ResponseError::Unknown(_)) | None => format!("unknown error code {code}"),
        Some(e) => e.to_string(), // "Name: description"
    }
}

/// Converts a non-zero Kafka error code into an `anyhow::Error`.
pub fn check(code: i16) -> Result<()> {
    if code == 0 {
        Ok(())
    } else {
        Err(KafkaError(code).into())
    }
}

/// A Kafka protocol error code surfaced as a Rust error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KafkaError(pub i16);

impl std::fmt::Display for KafkaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&error_text(self.0))
    }
}

impl std::error::Error for KafkaError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_port() {
        assert_eq!(
            split_host_port("localhost:9092").unwrap(),
            ("localhost".into(), 9092)
        );
        assert_eq!(split_host_port("kafka").unwrap(), ("kafka".into(), 9092));
        assert_eq!(split_host_port("[::1]:9093").unwrap(), ("::1".into(), 9093));
        assert_eq!(split_host_port("[::1]").unwrap(), ("::1".into(), 9092));
        assert_eq!(split_host_port("::1").unwrap(), ("::1".into(), 9092));
        assert!(split_host_port("host:abc").is_err());
        assert!(split_host_port("").is_err());
    }

    #[test]
    fn error_texts() {
        assert!(error_text(3).starts_with("UnknownTopicOrPartition"));
        assert_eq!(error_text(9999), "unknown error code 9999");
        assert!(check(0).is_ok());
        assert!(check(36).is_err());
    }
}
