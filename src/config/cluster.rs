use std::path::PathBuf;

use serde::Deserialize;
use url::Url;

use super::Secret;
use super::obfuscation::Obfuscation;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cluster {
    pub bootstrap_servers: Vec<String>,
    /// Defaults to `klens-<cluster name>`.
    pub client_id: Option<String>,
    pub tls: Option<Tls>,
    pub sasl: Option<Sasl>,
    pub schema_registry: Option<SchemaRegistry>,
    /// Hides parts of records from everyone who browses the cluster.
    pub obfuscation: Option<Obfuscation>,
    /// Omitted, klens only reads from the cluster. Set to `true` to let
    /// sessions holding the matching privilege change it.
    #[serde(default)]
    pub writable: bool,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Tls {
    pub ca_cert: Option<PathBuf>,
    /// PEM certificate and key to present to the brokers.
    pub client: Option<ClientCert>,
    pub insecure_skip_verify: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientCert {
    pub cert: PathBuf,
    pub key: PathBuf,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sasl {
    pub mechanism: SaslMechanism,
    pub username: String,
    pub password: Secret,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub enum SaslMechanism {
    #[serde(rename = "PLAIN")]
    Plain,
    #[serde(rename = "SCRAM-SHA-256")]
    ScramSha256,
    #[serde(rename = "SCRAM-SHA-512")]
    ScramSha512,
}

/// A Confluent-compatible Schema Registry.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchemaRegistry {
    pub url: Url,
    pub auth: Option<BasicAuth>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BasicAuth {
    pub username: String,
    pub password: Secret,
}

#[cfg(test)]
mod tests;
