//! Use the system OpenSSL 3 policy without changing process-wide defaults.
use super::AuthOptions;
use anyhow::{Context, Result, ensure};
use openssl::ssl::{SslConnector, SslFiletype, SslMethod, SslVerifyMode, SslVersion};
use openssl::x509::{X509, store::X509StoreBuilder};

pub(super) fn connector(a: &AuthOptions) -> Result<SslConnector> {
    openssl::init();
    if a.tls_fips {
        // SAFETY: null selects OpenSSL's initialized default library context.
        let enabled =
            unsafe { openssl_sys::EVP_default_properties_is_fips_enabled(std::ptr::null_mut()) };
        ensure!(enabled == 1, "OpenSSL FIPS default properties are disabled");
        openssl::md::Md::fetch(None, "SHA256", Some("provider=fips,fips=yes"))
            .context("OpenSSL FIPS provider is unavailable")?;
    }
    let mut builder = SslConnector::builder(SslMethod::tls_client())?;
    builder.set_min_proto_version(Some(SslVersion::TLS1_2))?;
    if a.tls_insecure {
        builder.set_verify(SslVerifyMode::NONE);
    } else if !a.tls_ca_file.is_empty() {
        let mut roots = X509StoreBuilder::new()?;
        let certs = X509::stack_from_pem(&std::fs::read(&a.tls_ca_file).context("read TLS CA")?)?;
        ensure!(!certs.is_empty(), "empty TLS CA file");
        for cert in certs {
            roots.add_cert(cert)?;
        }
        builder.set_cert_store(roots.build());
    }
    if !a.tls_cert_file.is_empty() {
        builder.set_certificate_chain_file(&a.tls_cert_file)?;
        builder.set_private_key_file(&a.tls_key_file, SslFiletype::PEM)?;
        builder.check_private_key()?;
    }
    Ok(builder.build())
}
