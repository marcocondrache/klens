use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, anyhow};
use indexmap::IndexMap;
use serde::de::{DeserializeOwned, Error as _};
use serde::{Deserialize, Deserializer};

mod auth;
mod cluster;
mod hosts;
mod mcp;
pub mod obfuscation;
mod secret;
mod tuning;

pub use auth::{Auth, Binding, Oidc, Privilege, Role, Session};
pub use cluster::{BasicAuth, ClientCert, Cluster, Sasl, SaslMechanism, SchemaRegistry, Tls};
pub use hosts::AllowedHost;
pub use mcp::Mcp;
pub use secret::{KeyMaterial, Secret};
pub use tuning::{
    IngestTuning, KafkaTuning, McpTuning, RecordLimits, ScanTuning, SchemaRegistryTuning,
    TailTuning, Tuning,
};

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    bind: Option<SocketAddr>,
    /// Hosts klens answers while `auth` is off, by name or IP address and
    /// optionally port. Any other `Host` gets 403 everywhere but `/health`
    /// and `/ready`, so a web page that points its own domain at klens cannot
    /// use it from a visitor's browser.
    #[serde(deserialize_with = "hosts::at_least_one")]
    pub allowed_hosts: Vec<AllowedHost>,
    pub log_level: LogLevel,
    /// Keyed by the name the UI shows, in the order it shows them.
    pub clusters: IndexMap<String, Cluster>,
    /// Without it, the UI and API are open to anyone who can reach them.
    pub auth: Option<Auth>,
    /// Serves MCP tools at `/mcp`. Without it, there is no `/mcp`.
    pub mcp: Option<Mcp>,
    pub tuning: Tuning,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            bind: None,
            allowed_hosts: AllowedHost::loopback(),
            log_level: LogLevel::default(),
            clusters: IndexMap::new(),
            auth: None,
            mcp: None,
            tuning: Tuning::default(),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    Off,
    Error,
    Warn,
    #[default]
    Info,
    Debug,
    Trace,
}

impl Config {
    pub fn load(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let path = path.as_ref();
        let yaml = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        parse(&yaml)
            .and_then(|config: Self| config.check().map(|()| config))
            .with_context(|| format!("invalid config {}", path.display()))
    }

    /// Without `auth`, the default listens on loopback alone, because
    /// `allowed_hosts` stops only browsers and any other machine that reaches
    /// the port can send `Host: localhost`.
    pub fn bind(&self) -> SocketAddr {
        self.bind.unwrap_or_else(|| {
            let ip = if self.auth.is_some() {
                Ipv4Addr::UNSPECIFIED
            } else {
                Ipv4Addr::LOCALHOST
            };
            SocketAddr::from((ip, 8080))
        })
    }

    fn check(&self) -> anyhow::Result<()> {
        let Some(mcp) = &self.mcp else {
            return Ok(());
        };
        if let Some(unknown) = mcp
            .clusters
            .iter()
            .flatten()
            .find(|name| !self.clusters.contains_key(*name))
        {
            anyhow::bail!("mcp.clusters names '{unknown}', which is not a configured cluster");
        }
        if mcp.bind == self.bind() {
            anyhow::bail!(
                "mcp.bind is {}, the address of bind, so give MCP a port of its own",
                mcp.bind
            );
        }
        Ok(())
    }

    pub fn mcp_warnings(&self) -> Vec<&'static str> {
        let Some(mcp) = &self.mcp else {
            return Vec::new();
        };
        let mut warnings = Vec::new();
        if mcp.secret.is_none() && mcp.writes() {
            warnings.push(
                "mcp.secret is unset and mcp.privileges names a write, so anyone who reaches \
                 mcp.bind can change a writable cluster",
            );
        }
        if mcp.writes() && mcp.reads_private_text() {
            warnings.push(
                "mcp.privileges names records or schema_text beside a write, so text an agent \
                 reads from Kafka could steer it to copy private data out through that write",
            );
        }
        warnings
    }

    pub fn writable_without_auth(&self) -> Vec<&str> {
        if self.auth.is_some() {
            return Vec::new();
        }
        self.clusters
            .iter()
            .filter(|(_, cluster)| cluster.writable)
            .map(|(name, _)| name.as_str())
            .collect()
    }
}

pub(crate) fn parse<T: DeserializeOwned>(yaml: &str) -> anyhow::Result<T> {
    ::config::Config::builder()
        .add_source(::config::File::from_str(yaml, ::config::FileFormat::Yaml))
        .build()
        .and_then(::config::Config::try_deserialize)
        .map_err(|error| anyhow!(error))
}

fn duration<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
    jiff::fmt::serde::unsigned_duration::required::deserialize(deserializer)
}

fn at_least_one_second<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
    let duration = duration(deserializer)?;
    if duration < Duration::from_secs(1) {
        return Err(D::Error::custom("must be at least 1s"));
    }
    Ok(duration)
}

#[cfg(test)]
mod tests;
