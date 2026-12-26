//! Loads kafko's TOML profile file.
//!
//! Layout (default `$XDG_CONFIG_HOME/kafko/config.toml`):
//!
//! ```toml
//! default_profile = "local"
//!
//! [profiles.local]
//! brokers = ["localhost:9092"]
//!
//! [profiles.prod]
//! brokers = ["kafka-0.prod:9093", "kafka-1.prod:9093"]
//! tls = true
//! sasl_mechanism = "SCRAM-SHA-512"
//! sasl_username = "kafko"
//! ```

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};
use serde::Deserialize;

/// A single named connection in config.toml. CLI flags override matching
/// profile fields at runtime (see `cli::resolve_client_options`).
#[derive(Debug, Default, Clone, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct Profile {
    pub brokers: Vec<String>,
    pub client_id: String,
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
    pub sasl_mechanism: String,
    pub sasl_username: String,
    pub sasl_password: String,
}

/// The parsed config.toml. `default_profile` names the profile used when no
/// `--profile` flag is given.
#[derive(Debug, Default, Clone, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct File {
    pub default_profile: String,
    pub profiles: BTreeMap<String, Profile>,
}

/// Directory kafko looks in for config.toml.
/// Resolution order: `$KAFKO_CONFIG_DIR`, `$XDG_CONFIG_HOME/kafko`, `~/.config/kafko`.
pub fn default_dir() -> Result<PathBuf> {
    if let Some(d) = non_empty_env("KAFKO_CONFIG_DIR") {
        return Ok(PathBuf::from(d));
    }
    if let Some(d) = non_empty_env("XDG_CONFIG_HOME") {
        return Ok(PathBuf::from(d).join("kafko"));
    }
    let home = std::env::home_dir().ok_or_else(|| anyhow!("cannot determine home directory"))?;
    Ok(home.join(".config").join("kafko"))
}

fn non_empty_env(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.is_empty())
}

/// Reads config.toml from `dir` (empty/None falls back to [`default_dir`]).
/// A missing file is not an error: an empty [`File`] is returned.
pub fn load(dir: Option<&Path>) -> Result<File> {
    let dir = match dir {
        Some(d) if !d.as_os_str().is_empty() => d.to_path_buf(),
        _ => default_dir()?,
    };
    let path = dir.join("config.toml");
    let text = match std::fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(File::default()),
        Err(e) => return Err(e).context("read config"),
    };
    toml::from_str(&text).with_context(|| format!("parse {}", path.display()))
}

impl File {
    /// Returns the profile to use given an explicit name. An empty name falls
    /// back to `default_profile`; with no default either, an empty profile is
    /// returned (no error).
    pub fn resolve(&self, name: &str) -> Result<Profile> {
        let name = if name.is_empty() {
            self.default_profile.as_str()
        } else {
            name
        };
        if name.is_empty() {
            return Ok(Profile::default());
        }
        match self.profiles.get(name) {
            Some(p) => Ok(p.clone()),
            None => bail!("profile {name:?} not found"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmpdir(tag: &str) -> PathBuf {
        let d =
            std::env::temp_dir().join(format!("kafko-config-test-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn load_missing_file_returns_empty() {
        let d = tmpdir("missing");
        let f = load(Some(&d)).unwrap();
        assert!(f.profiles.is_empty());
        assert_eq!(f.default_profile, "");
    }

    #[test]
    fn load_and_resolve() {
        let d = tmpdir("full");
        std::fs::write(
            d.join("config.toml"),
            r#"
default_profile = "local"

[profiles.local]
brokers = ["localhost:9092"]

[profiles.prod]
brokers = ["a:9093", "b:9093"]
tls = true
sasl_mechanism = "SCRAM-SHA-512"
sasl_username = "kafko"
unknown_field = "ignored"
"#,
        )
        .unwrap();
        let f = load(Some(&d)).unwrap();

        let p = f.resolve("").unwrap();
        assert_eq!(p.brokers, vec!["localhost:9092"]);

        let p = f.resolve("prod").unwrap();
        assert_eq!(p.brokers, vec!["a:9093", "b:9093"]);
        assert!(p.tls);
        assert_eq!(p.sasl_mechanism, "SCRAM-SHA-512");
        assert_eq!(p.sasl_username, "kafko");

        let err = f.resolve("nope").unwrap_err();
        assert_eq!(err.to_string(), r#"profile "nope" not found"#);
    }

    #[test]
    fn resolve_without_default_is_empty() {
        let f = File::default();
        assert_eq!(f.resolve("").unwrap(), Profile::default());
    }

    #[test]
    fn invalid_toml_is_error() {
        let d = tmpdir("invalid");
        std::fs::write(d.join("config.toml"), "this is = = not toml").unwrap();
        let err = load(Some(&d)).unwrap_err();
        assert!(format!("{err:#}").starts_with("parse "), "{err:#}");
    }
}
