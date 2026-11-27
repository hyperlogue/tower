//! Shared Allgather configuration, endpoint validation and pairing code format.
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::Deserialize;
use std::io::{Error, Result};

#[derive(Clone, Deserialize)]
#[serde(default)]
pub struct Config {
    pub managed: bool,
    pub url: String,
    pub policy_id: String,
    pub scopes: Option<Vec<String>>,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            managed: true,
            url: String::new(),
            policy_id: "tower".into(),
            scopes: None,
        }
    }
}
pub fn safe_url(input: &str, websocket: bool) -> Result<()> {
    let url = url::Url::parse(input).map_err(|_| Error::other("Invalid Allgather URL"))?;
    let secure = url.scheme() == if websocket { "wss" } else { "https" };
    let local = matches!(
        url.host_str(),
        Some("localhost" | "127.0.0.1" | "[::1]" | "::1")
    );
    if input.len() > 4096
        || url.username() != ""
        || url.password().is_some()
        || url.fragment().is_some()
        || !(secure || (local && url.scheme() == if websocket { "ws" } else { "http" }))
    {
        return Err(Error::other(
            "Allgather requires TLS except for loopback test endpoints",
        ));
    }
    Ok(())
}
impl Config {
    pub fn load(paths: &tower_pal::Paths) -> Result<Self> {
        #[derive(Default, Deserialize)]
        #[serde(default)]
        struct Root {
            allgather: Config,
        }
        let text = tower_pal::read_config(&paths.config_home.join("tower/config.toml"))?;
        let root: Root = text
            .map(|s| toml::from_str(&s))
            .transpose()
            .map_err(|_| Error::other("Invalid Allgather configuration"))?
            .unwrap_or_default();
        Ok(root.allgather)
    }
    pub fn permits_scope(&self, scope: &str) -> bool {
        if scope == "terminal:control" {
            return self
                .scopes
                .as_ref()
                .is_some_and(|scopes| scopes.iter().any(|s| s == scope));
        }
        self.scopes.as_ref().is_none_or(|configured| {
            configured
                .iter()
                .any(|s| s == scope || (scope != "acp:control" && s == "admin"))
        })
    }

    pub fn enrollment_scopes(&self, read_only: bool) -> Vec<String> {
        ["read", "send", "acp:control", "terminal:control"]
            .into_iter()
            .filter(|scope| (!read_only || *scope == "read") && self.permits_scope(scope))
            .map(str::to_owned)
            .collect()
    }
    pub fn validate(&self) -> Result<()> {
        safe_url(&self.url, true)?;
        if self.policy_id.is_empty()
            || self.policy_id.len() > 128
            || self.scopes.iter().flatten().any(|s| {
                !matches!(
                    s.as_str(),
                    "read"
                        | "send"
                        | "subscribe"
                        | "approve"
                        | "admin"
                        | "acp:control"
                        | "terminal:control"
                )
            })
        {
            return Err(Error::other("Invalid Allgather policy namespace or scopes"));
        }
        Ok(())
    }
}
pub fn valid_pairing_secret(value: &str) -> bool {
    value.len() == 43
        && URL_SAFE_NO_PAD
            .decode(value)
            .is_ok_and(|bytes| bytes.len() == 32 && URL_SAFE_NO_PAD.encode(bytes) == value)
}
pub fn origin(input: &str) -> Result<String> {
    let mut url = url::Url::parse(input)
        .map_err(|_| Error::other("Use an absolute Allgather HTTP(S) URL"))?;
    match url.scheme() {
        "wss" => {
            let _ = url.set_scheme("https");
        }
        "ws" => {
            let _ = url.set_scheme("http");
        }
        _ => {}
    }
    if !matches!(url.path(), "/" | "/tower") || url.query().is_some() || url.fragment().is_some() {
        return Err(Error::other(
            "Use the Allgather origin or its /tower endpoint without a query or fragment",
        ));
    }
    safe_url(url.as_str(), false)?;
    Ok(url.origin().ascii_serialization())
}
pub fn socket_url(origin: &str) -> String {
    format!(
        "{}/tower",
        origin
            .replacen("https:", "wss:", 1)
            .replacen("http:", "ws:", 1)
    )
}
pub fn configured_origin(paths: &tower_pal::Paths, supplied: Option<&str>) -> Result<String> {
    if let Some(url) = supplied {
        return origin(url);
    }
    if let Ok(bytes) = tower_pal::read_private(&paths.state.join("allgather-server")) {
        return origin(
            std::str::from_utf8(&bytes).map_err(|_| Error::other("Invalid enrollment binding"))?,
        );
    }
    origin(&Config::load(paths)?.url)
}
pub fn configured_url(paths: &tower_pal::Paths) -> Result<String> {
    Ok(socket_url(&configured_origin(paths, None)?))
}
pub fn enrollment_url(input: &str) -> Result<String> {
    Ok(socket_url(&origin(input)?))
}
pub fn validate_pairing_code(input: &str) -> Result<()> {
    if valid_pairing_secret(input) {
        Ok(())
    } else {
        Err(Error::other(
            "Pairing code must be an unpadded base64url encoding of 32 bytes",
        ))
    }
}
