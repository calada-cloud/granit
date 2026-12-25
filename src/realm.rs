use std::{
    env,
    sync::{Mutex, PoisonError},
    time::Duration,
};

use anyhow::{Context, ensure};
use reqwest::{Certificate, Client, redirect::Policy};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};

const TIMEOUT: Duration = Duration::from_secs(10);
const LIMIT: usize = 256 * 1024;
const DEFAULT_AUDIENCE: &str = "granit";

#[derive(Clone, Debug, PartialEq)]
pub struct Issuer {
    url: String,
    audience: String,
}

impl Issuer {
    pub fn new(url: &str, audience: &str) -> anyhow::Result<Self> {
        ensure!(
            url.starts_with("https://") && url.chars().all(is_plain),
            "IDENTITY_ISSUER has to be an https URL"
        );
        ensure!(
            !audience.is_empty() && audience.chars().all(is_plain),
            "IDENTITY_AUDIENCE has a character that is not allowed"
        );
        Ok(Self {
            url: url.to_owned(),
            audience: audience.to_owned(),
        })
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    pub fn audience(&self) -> &str {
        &self.audience
    }
}

fn is_plain(c: char) -> bool {
    c.is_ascii_alphanumeric() || "-._~:/".contains(c)
}

pub struct Realm {
    pub issuer: Issuer,
    http: Client,
    keys: Mutex<Option<String>>,
}

#[derive(Deserialize)]
struct Discovery {
    issuer: String,
    jwks_uri: String,
}

impl Realm {
    pub fn from_env() -> anyhow::Result<Option<Self>> {
        let set = |name| env::var(name).ok().filter(|value| !value.is_empty());
        let Some(url) = set("IDENTITY_ISSUER") else {
            return Ok(None);
        };
        let audience = set("IDENTITY_AUDIENCE");
        let issuer = Issuer::new(&url, audience.as_deref().unwrap_or(DEFAULT_AUDIENCE))?;
        let mut http = Client::builder()
            .https_only(true)
            .redirect(Policy::none())
            .timeout(TIMEOUT);
        if let Some(authorities) = set("IDENTITY_CA") {
            let authorities = Certificate::from_pem_bundle(authorities.as_bytes())
                .context("IDENTITY_CA cannot be read")?;
            for authority in authorities {
                http = http.add_root_certificate(authority);
            }
        }
        Ok(Some(Self {
            issuer,
            http: http.build()?,
            keys: Mutex::default(),
        }))
    }

    pub fn keys(&self) -> Option<String> {
        let keys = self.keys.lock().unwrap_or_else(PoisonError::into_inner);
        keys.clone()
    }

    pub async fn refresh(&self) -> anyhow::Result<bool> {
        let url = &self.issuer.url;
        let discovery: Discovery = self
            .get(&format!("{url}/.well-known/openid-configuration"))
            .await?;
        ensure!(
            discovery.issuer == *url,
            "the provider says its issuer is {}",
            discovery.issuer
        );
        let found = signing_keys(&self.get(&discovery.jwks_uri).await?)
            .context("the provider has no RS256 key")?;
        let mut keys = self.keys.lock().unwrap_or_else(PoisonError::into_inner);
        let changed = keys.as_ref() != Some(&found);
        *keys = Some(found);
        Ok(changed)
    }

    async fn get<T: DeserializeOwned>(&self, url: &str) -> anyhow::Result<T> {
        let mut response = self.http.get(url).send().await?.error_for_status()?;
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            body.extend_from_slice(&chunk);
            ensure!(
                body.len() <= LIMIT,
                "{url} answered more than {LIMIT} bytes"
            );
        }
        serde_json::from_slice(&body).with_context(|| format!("{url} cannot be read"))
    }
}

pub fn signing_keys(published: &Value) -> Option<String> {
    let text = |key: &Value, field: &str| key[field].as_str().map(str::to_owned);
    let mut keys: Vec<_> = published["keys"]
        .as_array()?
        .iter()
        .filter(|key| key["kty"] == "RSA")
        .filter(|key| key["use"].as_str().is_none_or(|purpose| purpose == "sig"))
        .filter(|key| key["alg"].as_str().is_none_or(|alg| alg == "RS256"))
        .filter_map(|key| Some((text(key, "kid")?, text(key, "n")?, text(key, "e")?)))
        .collect();
    keys.sort();
    let keys: Vec<_> = keys
        .into_iter()
        .map(|(kid, n, e)| {
            json!({ "kid": kid, "kty": "RSA", "use": "sig", "alg": "RS256", "n": n, "e": e })
        })
        .collect();
    (!keys.is_empty()).then(|| json!({ "keys": keys }).to_string())
}
