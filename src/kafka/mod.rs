//! A small, pure-Rust Kafka client built on the `kafka-protocol` wire types.
//!
//! Classic consumer groups with range assignment, explicit offset management,
//! admin, produce and fetch. The default build uses rustls. Optional features
//! add system OpenSSL, OIDC client credentials and Kerberos.

pub mod admin;
pub mod auth;
pub mod client;
pub mod conn;
pub mod consumer;
pub mod group;
pub mod producer;
pub mod records;

pub use client::Client;
pub use consumer::{ConsumeOptions, Consumer};
pub use producer::{ProduceRecord, Producer, ProducerOptions};
pub use records::Record;

/// TLS and SASL settings. The zero value disables both. For mTLS,
/// `tls_cert_file` and `tls_key_file` must be set together.
/// `sasl_password` falls back to `$KAFKO_SASL_PASSWORD` when empty.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AuthOptions {
    pub tls: bool,
    pub tls_ca_file: String,
    pub tls_cert_file: String,
    pub tls_key_file: String,
    pub tls_openssl: bool,
    pub tls_fips: bool,
    pub oauth_token_file: String,
    pub oauth_token_url: String,
    pub oauth_scope: String,
    pub oauth_ca_file: String,
    pub kerberos_service: String,
    pub tls_insecure: bool,
    /// PLAIN | SCRAM-SHA-256 | SCRAM-SHA-512 | OAUTHBEARER | GSSAPI
    pub sasl_mechanism: String,
    pub sasl_username: String,
    pub sasl_password: String,
}

/// Connection settings shared by every client kafko builds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClientOptions {
    pub brokers: Vec<String>,
    /// Defaults to "kafko-rs".
    pub client_id: String,
    pub auth: AuthOptions,
}

/// What a poll yields: a record, or a non-fatal error worth reporting.
#[derive(Debug)]
pub enum Event {
    Record(Record),
    Error(anyhow::Error),
}
