//! RFC 7628 bearer exchange. Fetch credentials afresh for each new connection.
use super::{AuthOptions, SaslSession};
use anyhow::{Context, Result, bail, ensure};

#[derive(Clone)]
pub(super) enum Source {
    Environment,
    File(String),
    #[cfg(feature = "oidc")]
    Endpoint(Box<Endpoint>),
}

impl Source {
    pub fn new(a: &AuthOptions) -> Result<Self> {
        if !a.oauth_token_url.is_empty() {
            ensure!(
                a.oauth_token_file.is_empty(),
                "choose one OAuth token source"
            );
            #[cfg(feature = "oidc")]
            return Ok(Self::Endpoint(Box::new(Endpoint::new(a)?)));
            #[cfg(not(feature = "oidc"))]
            bail!("OIDC client credentials require a build with --features oidc");
        }
        ensure!(
            a.oauth_scope.is_empty() && a.oauth_ca_file.is_empty(),
            "OAuth scope and CA require --oauth-token-url"
        );
        if !a.oauth_token_file.is_empty() {
            return Ok(Self::File(a.oauth_token_file.clone()));
        }
        ensure!(
            std::env::var_os("KAFKO_OAUTH_TOKEN").is_some(),
            "provide KAFKO_OAUTH_TOKEN, --oauth-token-file or --oauth-token-url"
        );
        Ok(Self::Environment)
    }

    pub async fn session(&self) -> Result<Bearer> {
        let token = match self {
            Self::Environment => {
                std::env::var("KAFKO_OAUTH_TOKEN").context("read KAFKO_OAUTH_TOKEN")?
            }
            Self::File(path) => {
                let path = path.clone();
                tokio::task::spawn_blocking(move || std::fs::read_to_string(path))
                    .await??
                    .trim_end_matches(['\r', '\n'])
                    .to_owned()
            }
            #[cfg(feature = "oidc")]
            Self::Endpoint(ep) => ep.token().await?,
        };
        Bearer::new(token)
    }
}

pub(super) struct Bearer(Option<String>);
impl Bearer {
    fn new(token: String) -> Result<Self> {
        let bare = token.trim_end_matches('=');
        ensure!(
            !bare.is_empty()
                && bare
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"-._~+/".contains(&c)),
            "invalid bearer token"
        );
        Ok(Self(Some(token)))
    }
}

impl SaslSession for Bearer {
    fn step(&mut self, server: Option<&[u8]>) -> Result<Option<Vec<u8>>> {
        if let Some(token) = self.0.take() {
            return Ok(Some(
                format!("n,,\x01auth=Bearer {token}\x01\x01").into_bytes(),
            ));
        }
        if server != Some(&[][..]) {
            bail!("broker rejected OAuth bearer token")
        }
        Ok(None)
    }
}

#[cfg(feature = "oidc")]
#[derive(Clone)]
pub(super) struct Endpoint {
    client: reqwest::Client,
    url: reqwest::Url,
    id: String,
    scope: String,
}

#[cfg(feature = "oidc")]
impl Endpoint {
    fn new(a: &AuthOptions) -> Result<Self> {
        let url =
            reqwest::Url::parse(&a.oauth_token_url).context("invalid OAuth token endpoint")?;
        ensure!(
            url.scheme() == "https"
                && url.username().is_empty()
                && url.password().is_none()
                && url.fragment().is_none(),
            "use an HTTPS token endpoint without credentials or fragment"
        );
        ensure!(
            !a.sasl_username.is_empty(),
            "set the OIDC client ID with --sasl-username"
        );
        let mut client = reqwest::Client::builder()
            .tls_backend_native()
            .https_only(true)
            .timeout(std::time::Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none());
        if !a.oauth_ca_file.is_empty() {
            let certs = reqwest::Certificate::from_pem_bundle(&std::fs::read(&a.oauth_ca_file)?)?;
            ensure!(!certs.is_empty(), "empty OAuth CA bundle");
            client = client.tls_certs_only(certs);
        }
        Ok(Self {
            client: client.build()?,
            url,
            id: a.sasl_username.clone(),
            scope: a.oauth_scope.clone(),
        })
    }

    async fn token(&self) -> Result<String> {
        let secret = std::env::var("KAFKO_OAUTH_CLIENT_SECRET")
            .ok()
            .filter(|s| !s.is_empty())
            .context("set KAFKO_OAUTH_CLIENT_SECRET")?;
        let mut form = vec![("grant_type", "client_credentials")];
        if !self.scope.is_empty() {
            form.push(("scope", &self.scope));
        }
        let mut resp = self
            .client
            .post(self.url.clone())
            .basic_auth(form_component(&self.id), Some(form_component(&secret)))
            .form(&form)
            .send()
            .await
            .map_err(|e| e.without_url())?;
        ensure!(
            resp.status().is_success(),
            "OAuth token endpoint returned {}",
            resp.status()
        );
        let mut body = Vec::new();
        while let Some(chunk) = resp.chunk().await.map_err(|e| e.without_url())? {
            ensure!(
                body.len() + chunk.len() <= 1024 * 1024,
                "OAuth token response too large"
            );
            body.extend_from_slice(&chunk);
        }
        parse_response(&body)
    }
}

#[cfg(feature = "oidc")]
fn form_component(s: &str) -> String {
    form_urlencoded::byte_serialize(s.as_bytes()).collect()
}

#[cfg(feature = "oidc")]
fn parse_response(body: &[u8]) -> Result<String> {
    #[derive(serde::Deserialize)]
    struct Token {
        access_token: String,
        token_type: String,
        expires_in: Option<u64>,
    }
    let t: Token = serde_json::from_slice(body)
        .map_err(|_| anyhow::anyhow!("invalid OAuth token response"))?;
    ensure!(
        t.token_type.eq_ignore_ascii_case("bearer") && t.expires_in != Some(0),
        "expected an unexpired bearer token"
    );
    Ok(t.access_token)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bearer_exchange() {
        let mut s = Bearer::new("a.b-c_1==".into()).unwrap();
        assert_eq!(
            s.step(None).unwrap().unwrap(),
            b"n,,\x01auth=Bearer a.b-c_1==\x01\x01"
        );
        assert!(s.step(Some(b"")).unwrap().is_none());
        assert!(s.step(Some(b"error")).is_err());
        for v in ["", "a\x01x=y", "a\nb", " "] {
            assert!(Bearer::new(v.into()).is_err());
        }
    }
    #[cfg(feature = "oidc")]
    #[test]
    fn token_response() {
        assert_eq!(form_component("a: b&"), "a%3A+b%26");
        assert_eq!(
            parse_response(br#"{"token_type":"Bearer","access_token":"abc","expires_in":10}"#)
                .unwrap(),
            "abc"
        );
        assert!(
            parse_response(br#"{"token_type":"bearer","access_token":"abc","expires_in":0}"#)
                .is_err()
        );
        assert!(parse_response(br#"{"access_token":"abc","token_type":"other"}"#).is_err());
    }
}
