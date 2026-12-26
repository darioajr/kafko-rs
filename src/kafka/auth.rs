//! Per-client TLS and SASL configuration.
#[cfg(feature = "kerberos")]
mod kerberos;
mod oauth;
#[cfg(feature = "openssl-tls")]
mod system_tls;

use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use hmac::{Hmac, KeyInit, Mac};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
use sha2::{Digest, Sha256, Sha512};

use super::AuthOptions;

/// Env var consulted when no SASL password is configured.
pub const PASSWORD_ENV: &str = "KAFKO_SASL_PASSWORD";

// ---------------------------------------------------------------------------
// TLS
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub enum Tls {
    Rustls(Arc<ClientConfig>),
    #[cfg(feature = "openssl-tls")]
    OpenSsl(openssl::ssl::SslConnector),
}

impl AuthOptions {
    fn tls_enabled(&self) -> bool {
        self.tls
            || self.tls_openssl
            || self.tls_fips
            || !self.tls_ca_file.is_empty()
            || !self.tls_cert_file.is_empty()
            || !self.tls_key_file.is_empty()
    }
}

pub fn build_tls(a: &AuthOptions) -> Result<Option<Tls>> {
    if !a.tls_enabled() {
        return Ok(None);
    }
    if a.tls_cert_file.is_empty() != a.tls_key_file.is_empty() {
        bail!("both --tls-cert and --tls-key are required for mTLS");
    }
    if a.tls_fips && a.tls_insecure {
        bail!("--tls-fips requires certificate verification")
    }
    if a.tls_openssl || a.tls_fips {
        #[cfg(feature = "openssl-tls")]
        return Ok(Some(Tls::OpenSsl(system_tls::connector(a)?)));
        #[cfg(not(feature = "openssl-tls"))]
        bail!("system TLS requires a build with --features openssl-tls");
    }
    // ring keeps cross/musl builds C-toolchain-only (aws-lc-rs needs cmake);
    // it lacks post-quantum key exchange, which Kafka brokers don't need.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .context("tls protocol versions")?;

    let builder = if a.tls_insecure {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoVerifier(provider)))
    } else {
        builder.with_root_certificates(root_store(&a.tls_ca_file)?)
    };

    let cfg = if !a.tls_cert_file.is_empty() || !a.tls_key_file.is_empty() {
        let certs = CertificateDer::pem_file_iter(&a.tls_cert_file)
            .and_then(|it| it.collect::<Result<Vec<_>, _>>())
            .map_err(|e| anyhow!("load keypair: read {}: {e}", a.tls_cert_file))?;
        if certs.is_empty() {
            bail!("load keypair: no certificate found in {}", a.tls_cert_file);
        }
        let key = PrivateKeyDer::from_pem_file(&a.tls_key_file)
            .map_err(|e| anyhow!("load keypair: read {}: {e}", a.tls_key_file))?;
        builder
            .with_client_auth_cert(certs, key)
            .context("load keypair")?
    } else {
        builder.with_no_client_auth()
    };
    Ok(Some(Tls::Rustls(Arc::new(cfg))))
}

fn root_store(ca_file: &str) -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    if !ca_file.is_empty() {
        let certs = CertificateDer::pem_file_iter(ca_file)
            .and_then(|it| it.collect::<Result<Vec<_>, _>>())
            .map_err(|e| anyhow!("read ca: {ca_file}: {e}"))?;
        let (added, _) = roots.add_parsable_certificates(certs);
        if added == 0 {
            bail!("invalid CA certificate");
        }
        return Ok(roots);
    }
    let native = rustls_native_certs::load_native_certs();
    roots.add_parsable_certificates(native.certs);
    if roots.is_empty() {
        bail!(
            "no system CA certificates found (pass --tls-ca, or set SSL_CERT_FILE); errors: {:?}",
            native.errors
        );
    }
    Ok(roots)
}

/// Accepts any server certificate. Only used with `--tls-insecure`.
#[derive(Debug)]
struct NoVerifier(Arc<rustls::crypto::CryptoProvider>);

impl ServerCertVerifier for NoVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

// ---------------------------------------------------------------------------
// SASL
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mechanism {
    Plain,
    OAuthBearer,
    Gssapi,
    ScramSha256,
    ScramSha512,
}

impl Mechanism {
    pub fn name(self) -> &'static str {
        match self {
            Mechanism::OAuthBearer => "OAUTHBEARER",
            Mechanism::Gssapi => "GSSAPI",
            Mechanism::Plain => "PLAIN",
            Mechanism::ScramSha256 => "SCRAM-SHA-256",
            Mechanism::ScramSha512 => "SCRAM-SHA-512",
        }
    }
}

#[derive(Clone)]
pub struct SaslConfig {
    pub mechanism: Mechanism,
    username: String,
    password: String,
    oauth: Option<oauth::Source>,
    service: String,
    #[cfg(feature = "openssl-tls")]
    openssl: bool,
}

impl std::fmt::Debug for SaslConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SaslConfig")
            .field("mechanism", &self.mechanism)
            .finish_non_exhaustive()
    }
}

pub fn build_sasl(a: &AuthOptions) -> Result<Option<SaslConfig>> {
    if a.sasl_mechanism != "OAUTHBEARER"
        && (!a.oauth_token_file.is_empty()
            || !a.oauth_token_url.is_empty()
            || !a.oauth_scope.is_empty()
            || !a.oauth_ca_file.is_empty())
    {
        bail!("OAuth options require --sasl-mechanism OAUTHBEARER");
    }
    if !a.kerberos_service.is_empty() && a.sasl_mechanism != "GSSAPI" {
        bail!("--kerberos-service requires GSSAPI");
    }
    let mechanism = match a.sasl_mechanism.as_str() {
        "" => return Ok(None),
        "PLAIN" => Mechanism::Plain,
        "SCRAM-SHA-256" => Mechanism::ScramSha256,
        "SCRAM-SHA-512" => Mechanism::ScramSha512,
        "OAUTHBEARER" => Mechanism::OAuthBearer,
        "GSSAPI" => Mechanism::Gssapi,
        other => bail!("unsupported SASL mechanism {other:?}"),
    };
    let mut cfg = SaslConfig {
        mechanism,
        username: String::new(),
        password: String::new(),
        oauth: None,
        service: String::new(),
        #[cfg(feature = "openssl-tls")]
        openssl: a.tls_openssl || a.tls_fips,
    };
    match mechanism {
        Mechanism::OAuthBearer => {
            if !a.tls_enabled() || a.tls_insecure {
                bail!("OAUTHBEARER requires verified TLS")
            }
            cfg.oauth = Some(oauth::Source::new(a)?);
        }
        Mechanism::Gssapi => {
            if !cfg!(feature = "kerberos") {
                bail!("GSSAPI requires a build with --features kerberos")
            }
            cfg.service = if a.kerberos_service.is_empty() {
                "kafka".into()
            } else {
                a.kerberos_service.clone()
            };
            if cfg.service.contains(['@', '/', '\0']) {
                bail!("expected a Kerberos service name without host or realm")
            }
        }
        _ => {
            if a.sasl_username.is_empty() {
                bail!("--sasl-username is required for PLAIN or SCRAM")
            }
            cfg.username = a.sasl_username.clone();
            cfg.password = if a.sasl_password.is_empty() {
                std::env::var(PASSWORD_ENV).unwrap_or_default()
            } else {
                a.sasl_password.clone()
            };
        }
    }
    Ok(Some(cfg))
}

/// One SASL exchange. `step` receives the previous server message (None on
/// the first call) and returns the next client message, or `None` once the
/// exchange is complete.
pub trait SaslSession: Send {
    fn step(&mut self, server: Option<&[u8]>) -> Result<Option<Vec<u8>>>;
}

impl SaslConfig {
    pub async fn session(&self, _host: &str) -> Result<Box<dyn SaslSession>> {
        Ok(match self.mechanism {
            Mechanism::OAuthBearer => Box::new(
                self.oauth
                    .as_ref()
                    .context("missing OAuth source")?
                    .session()
                    .await?,
            ),
            #[cfg(feature = "kerberos")]
            Mechanism::Gssapi => Box::new(kerberos::Kerberos::new(&self.service, _host)?),
            #[cfg(not(feature = "kerberos"))]
            Mechanism::Gssapi => bail!("GSSAPI requires --features kerberos"),
            Mechanism::Plain => Box::new(Plain {
                user: self.username.clone(),
                pass: self.password.clone(),
                sent: false,
            }),
            Mechanism::ScramSha256 | Mechanism::ScramSha512 => {
                let hash = match self.mechanism {
                    #[cfg(feature = "openssl-tls")]
                    Mechanism::ScramSha256 if self.openssl => ScramHash::OpenSslSha256,
                    #[cfg(feature = "openssl-tls")]
                    Mechanism::ScramSha512 if self.openssl => ScramHash::OpenSslSha512,
                    Mechanism::ScramSha256 => ScramHash::Sha256,
                    _ => ScramHash::Sha512,
                };
                Box::new(Scram::new(
                    hash,
                    &self.username,
                    &self.password,
                    hash.nonce()?,
                ))
            }
        })
    }
}

struct Plain {
    user: String,
    pass: String,
    sent: bool,
}

impl SaslSession for Plain {
    fn step(&mut self, _server: Option<&[u8]>) -> Result<Option<Vec<u8>>> {
        if self.sent {
            return Ok(None);
        }
        self.sent = true;
        let mut msg = Vec::with_capacity(self.user.len() + self.pass.len() + 2);
        msg.push(0);
        msg.extend_from_slice(self.user.as_bytes());
        msg.push(0);
        msg.extend_from_slice(self.pass.as_bytes());
        Ok(Some(msg))
    }
}

#[derive(Debug, Clone, Copy)]
pub enum ScramHash {
    Sha256,
    Sha512,
    #[cfg(feature = "openssl-tls")]
    OpenSslSha256,
    #[cfg(feature = "openssl-tls")]
    OpenSslSha512,
}

impl ScramHash {
    #[cfg(feature = "openssl-tls")]
    fn digest(self) -> openssl::hash::MessageDigest {
        match self {
            Self::Sha256 | Self::OpenSslSha256 => openssl::hash::MessageDigest::sha256(),
            Self::Sha512 | Self::OpenSslSha512 => openssl::hash::MessageDigest::sha512(),
        }
    }

    fn nonce(self) -> Result<String> {
        let mut raw = [0u8; 24];
        #[cfg(feature = "openssl-tls")]
        if matches!(self, Self::OpenSslSha256 | Self::OpenSslSha512) {
            openssl::rand::rand_bytes(&mut raw)?;
            return Ok(B64.encode(raw));
        }
        getrandom::fill(&mut raw).map_err(|e| anyhow!("generate nonce: {e}"))?;
        Ok(B64.encode(raw))
    }

    fn hmac(self, key: &[u8], data: &[u8]) -> Result<Vec<u8>> {
        Ok(match self {
            #[cfg(feature = "openssl-tls")]
            Self::OpenSslSha256 | Self::OpenSslSha512 => {
                let md = self.digest();
                let k = openssl::pkey::PKey::hmac(key)?;
                let mut signer = openssl::sign::Signer::new(md, &k)?;
                signer.update(data)?;
                signer.sign_to_vec()?
            }
            ScramHash::Sha256 => {
                let mut m = <Hmac<Sha256> as KeyInit>::new_from_slice(key).expect("hmac key");
                m.update(data);
                m.finalize().into_bytes().to_vec()
            }
            ScramHash::Sha512 => {
                let mut m = <Hmac<Sha512> as KeyInit>::new_from_slice(key).expect("hmac key");
                m.update(data);
                m.finalize().into_bytes().to_vec()
            }
        })
    }

    fn hash(self, data: &[u8]) -> Result<Vec<u8>> {
        Ok(match self {
            #[cfg(feature = "openssl-tls")]
            Self::OpenSslSha256 | Self::OpenSslSha512 => {
                openssl::hash::hash(self.digest(), data)?.to_vec()
            }
            ScramHash::Sha256 => Sha256::digest(data).to_vec(),
            ScramHash::Sha512 => Sha512::digest(data).to_vec(),
        })
    }

    fn salted_password(self, password: &[u8], salt: &[u8], rounds: u32) -> Result<Vec<u8>> {
        Ok(match self {
            #[cfg(feature = "openssl-tls")]
            Self::OpenSslSha256 | Self::OpenSslSha512 => {
                let md = self.digest();
                let mut out = vec![0u8; md.size()];
                let iterations = i32::try_from(rounds).context("invalid SCRAM iteration count")?;
                openssl::pkcs5::pbkdf2_hmac(password, salt, iterations as usize, md, &mut out)?;
                out
            }
            ScramHash::Sha256 => {
                let mut out = [0u8; 32];
                pbkdf2::pbkdf2_hmac::<Sha256>(password, salt, rounds, &mut out);
                out.to_vec()
            }
            ScramHash::Sha512 => {
                let mut out = [0u8; 64];
                pbkdf2::pbkdf2_hmac::<Sha512>(password, salt, rounds, &mut out);
                out.to_vec()
            }
        })
    }
}

enum ScramState {
    Initial,
    SentClientFirst,
    SentClientFinal { server_signature: Vec<u8> },
    Done,
}

/// RFC 5802 SCRAM client (no channel binding).
pub struct Scram {
    hash: ScramHash,
    user: String,
    pass: String,
    nonce: String,
    state: ScramState,
}

impl Scram {
    pub fn new(hash: ScramHash, user: &str, pass: &str, nonce: String) -> Self {
        Scram {
            hash,
            user: user.replace('=', "=3D").replace(',', "=2C"),
            pass: pass.to_string(),
            nonce,
            state: ScramState::Initial,
        }
    }

    fn client_first_bare(&self) -> String {
        format!("n={},r={}", self.user, self.nonce)
    }
}

impl SaslSession for Scram {
    fn step(&mut self, server: Option<&[u8]>) -> Result<Option<Vec<u8>>> {
        match std::mem::replace(&mut self.state, ScramState::Done) {
            ScramState::Initial => {
                self.state = ScramState::SentClientFirst;
                Ok(Some(
                    format!("n,,{}", self.client_first_bare()).into_bytes(),
                ))
            }
            ScramState::SentClientFirst => {
                let server_first = std::str::from_utf8(server.unwrap_or_default())
                    .context("scram: server-first-message is not UTF-8")?;
                let attrs = parse_attrs(server_first);
                if let Some(e) = attrs.iter().find(|(k, _)| *k == 'e') {
                    bail!("scram: server error: {}", e.1);
                }
                let get = |k: char| {
                    attrs
                        .iter()
                        .find(|(a, _)| *a == k)
                        .map(|(_, v)| *v)
                        .ok_or_else(|| anyhow!("scram: server-first-message missing {k:?}"))
                };
                let server_nonce = get('r')?;
                if !server_nonce.starts_with(&self.nonce) {
                    bail!("scram: server nonce does not extend client nonce");
                }
                let salt = B64.decode(get('s')?).context("scram: invalid salt")?;
                let rounds: u32 = get('i')?
                    .parse()
                    .context("scram: invalid iteration count")?;
                if rounds == 0 {
                    bail!("scram: invalid iteration count 0");
                }

                let h = self.hash;
                let salted = h.salted_password(self.pass.as_bytes(), &salt, rounds)?;
                let client_key = h.hmac(&salted, b"Client Key")?;
                let stored_key = h.hash(&client_key)?;
                let without_proof = format!("c=biws,r={server_nonce}");
                let auth_message = format!(
                    "{},{server_first},{without_proof}",
                    self.client_first_bare()
                );
                let client_sig = h.hmac(&stored_key, auth_message.as_bytes())?;
                let proof: Vec<u8> = client_key
                    .iter()
                    .zip(client_sig.iter())
                    .map(|(a, b)| a ^ b)
                    .collect();
                let server_key = h.hmac(&salted, b"Server Key")?;
                let server_signature = h.hmac(&server_key, auth_message.as_bytes())?;

                self.state = ScramState::SentClientFinal { server_signature };
                Ok(Some(
                    format!("{without_proof},p={}", B64.encode(proof)).into_bytes(),
                ))
            }
            ScramState::SentClientFinal { server_signature } => {
                let server_final = std::str::from_utf8(server.unwrap_or_default())
                    .context("scram: server-final-message is not UTF-8")?;
                let attrs = parse_attrs(server_final);
                if let Some((_, e)) = attrs.iter().find(|(k, _)| *k == 'e') {
                    bail!("scram: server error: {e}");
                }
                let v = attrs
                    .iter()
                    .find(|(k, _)| *k == 'v')
                    .map(|(_, v)| *v)
                    .ok_or_else(|| anyhow!("scram: server-final-message missing verifier"))?;
                if B64.decode(v).ok().as_deref() != Some(server_signature.as_slice()) {
                    bail!("scram: server signature mismatch");
                }
                Ok(None)
            }
            ScramState::Done => Ok(None),
        }
    }
}

fn parse_attrs(msg: &str) -> Vec<(char, &str)> {
    msg.split(',')
        .filter_map(|part| {
            let mut chars = part.chars();
            let k = chars.next()?;
            (chars.next() == Some('=')).then(|| (k, &part[2..]))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// RFC 7677 §3 test vector.
    #[test]
    fn scram_sha256_rfc7677() {
        check_sha256(ScramHash::Sha256);
        #[cfg(feature = "openssl-tls")]
        check_sha256(ScramHash::OpenSslSha256);
    }

    fn check_sha256(hash: ScramHash) {
        let mut s = Scram::new(hash, "user", "pencil", "rOprNGfwEbeRWgbNEkqO".into());
        let first = s.step(None).unwrap().unwrap();
        assert_eq!(first, b"n,,n=user,r=rOprNGfwEbeRWgbNEkqO");

        let server_first = b"r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        let fin = s.step(Some(server_first)).unwrap().unwrap();
        assert_eq!(
            String::from_utf8(fin).unwrap(),
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
        );

        let done = s
            .step(Some(b"v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="))
            .unwrap();
        assert!(done.is_none());
    }

    #[test]
    fn scram_rejects_bad_server_signature() {
        let mut s = Scram::new(
            ScramHash::Sha256,
            "user",
            "pencil",
            "rOprNGfwEbeRWgbNEkqO".into(),
        );
        s.step(None).unwrap();
        s.step(Some(b"r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"))
            .unwrap();
        assert!(s.step(Some(b"v=AAAA")).is_err());
    }

    #[test]
    fn scram_escapes_username() {
        let s = Scram::new(ScramHash::Sha512, "a=b,c", "x", "n".into());
        assert_eq!(s.client_first_bare(), "n=a=3Db=2Cc,r=n");
    }

    #[tokio::test]
    async fn plain_message() {
        let cfg = build_sasl(&AuthOptions {
            sasl_mechanism: "PLAIN".into(),
            sasl_username: "app".into(),
            sasl_password: "secret".into(),
            ..Default::default()
        })
        .unwrap()
        .unwrap();
        let mut s = cfg.session("localhost").await.unwrap();
        assert_eq!(s.step(None).unwrap().unwrap(), b"\0app\0secret");
        assert!(s.step(Some(b"")).unwrap().is_none());
    }

    #[test]
    fn sasl_validation() {
        let mut a = AuthOptions::default();
        assert!(build_sasl(&a).unwrap().is_none());
        a.sasl_mechanism = "PLAIN".into();
        assert!(
            build_sasl(&a)
                .unwrap_err()
                .to_string()
                .contains("--sasl-username")
        );
        a.sasl_username = "u".into();
        a.sasl_mechanism = "INVALID".into();
        assert!(
            build_sasl(&a)
                .unwrap_err()
                .to_string()
                .contains("unsupported SASL mechanism")
        );
    }

    #[test]
    fn oauth_requires_verified_tls_and_one_source() {
        let mut a = AuthOptions {
            sasl_mechanism: "OAUTHBEARER".into(),
            oauth_token_file: "rotated.token".into(),
            ..Default::default()
        };
        assert!(build_sasl(&a).is_err());
        a.tls = true;
        assert_eq!(
            build_sasl(&a).unwrap().unwrap().mechanism,
            Mechanism::OAuthBearer
        );
        a.tls_insecure = true;
        assert!(build_sasl(&a).is_err());
        a.tls_insecure = false;
        a.oauth_token_url = "https://localhost/token".into();
        assert!(build_sasl(&a).is_err());
        a.oauth_token_file.clear();
        a.sasl_username = "client".into();
        a.oauth_token_url = "http://localhost/token".into();
        assert!(build_sasl(&a).is_err());
    }

    #[test]
    fn optional_mechanisms_fail_closed() {
        let mut a = AuthOptions {
            tls_fips: true,
            tls_insecure: true,
            ..Default::default()
        };
        assert!(build_tls(&a).is_err());
        a.tls_fips = false;
        a.tls_openssl = true;
        assert_eq!(build_tls(&a).is_ok(), cfg!(feature = "openssl-tls"));
        a.sasl_mechanism = "GSSAPI".into();
        assert_eq!(build_sasl(&a).is_ok(), cfg!(feature = "kerberos"));
        a.kerberos_service = "kafka@host".into();
        assert!(build_sasl(&a).is_err());
    }

    #[test]
    fn tls_disabled_by_default() {
        assert!(build_tls(&AuthOptions::default()).unwrap().is_none());
    }

    #[test]
    fn tls_requires_cert_and_key_together() {
        let a = AuthOptions {
            tls: true,
            tls_insecure: true,
            tls_cert_file: "client.pem".into(),
            ..Default::default()
        };
        let err = build_tls(&a).unwrap_err().to_string();
        assert!(err.contains("both --tls-cert and --tls-key"), "{err}");
    }
}
