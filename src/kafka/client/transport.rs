use std::time::Duration;

use krafka::Kafka;
use krafka::admin::AdminClient as KrafkaAdmin;
use krafka::auth::{AuthConfig, TlsConfig as KrafkaTlsConfig};
use krafka::consumer::Consumer;
use krafka::producer::Producer;
use secrecy::ExposeSecret;

use crate::config::{self, KafkaTuning, Sasl, SaslMechanism, Tls};
use crate::kafka::error::KafkaError;

const CLIENT_ID_PREFIX: &str = "klens";

pub(super) struct Transport {
    pub(super) kafka: Kafka,
    pub(super) admin: KrafkaAdmin,
    /// krafka shows the metadata cache its clients share only through a
    /// consumer. This one is never assigned a partition, so it fetches nothing.
    pub(super) metadata: Consumer,
    request_timeout: Duration,
}

#[derive(Clone)]
pub(super) struct Connector {
    bootstrap_servers: String,
    client_id: String,
    request_timeout: Duration,
    connect_timeout: Duration,
    max_in_flight_requests: usize,
    max_response_size: usize,
    auth: Option<AuthConfig>,
}

impl Connector {
    pub(super) fn new(name: &str, cluster: &config::Cluster, tuning: &KafkaTuning) -> Self {
        Self {
            bootstrap_servers: cluster.bootstrap_servers.join(","),
            client_id: cluster
                .client_id
                .clone()
                .unwrap_or_else(|| format!("{CLIENT_ID_PREFIX}-{name}")),
            request_timeout: tuning.request_timeout.max(tuning.connect_timeout),
            connect_timeout: tuning.connect_timeout,
            max_in_flight_requests: tuning.max_in_flight_requests.get(),
            max_response_size: tuning.max_response_bytes(),
            auth: krafka_auth(cluster),
        }
    }

    pub(super) async fn connect(&self) -> Result<Kafka, KafkaError> {
        let mut builder = Kafka::builder(self.bootstrap_servers.clone())
            .client_id(self.client_id.clone())
            .request_timeout(self.request_timeout)
            .connect_timeout(self.connect_timeout)
            .max_in_flight_requests(self.max_in_flight_requests)
            .max_response_size(self.max_response_size)
            .tcp_nodelay(true);

        if let Some(auth) = &self.auth {
            builder = builder.security(auth.clone());
        }

        Ok(builder.connect().await?)
    }
}

impl Transport {
    pub(super) async fn connect(connector: &Connector) -> Result<Self, KafkaError> {
        let kafka = connector.connect().await?;
        let admin = kafka
            .admin()
            .default_api_timeout(connector.request_timeout)
            .metrics_push(false);
        let metadata = kafka
            .consumer_without_group()
            .metrics_push(false)
            .build()
            .await?;

        Ok(Self {
            kafka,
            admin,
            metadata,
            request_timeout: connector.request_timeout,
        })
    }

    pub(super) async fn producer(&self) -> Result<Producer, KafkaError> {
        let request_timeout = self.request_timeout;
        // krafka retries a retriable error until the delivery timeout, and
        // only idempotence keeps a resend from storing the record twice.
        Ok(self
            .kafka
            .producer()
            .linger(Duration::ZERO)
            .max_block(request_timeout)
            .delivery_timeout(request_timeout)
            .idempotent(true)
            .metrics_push(false)
            .build()
            .await?)
    }
}

fn krafka_auth(cluster: &config::Cluster) -> Option<AuthConfig> {
    let tls = cluster.tls.as_ref().map(krafka_tls);
    match (&cluster.sasl, tls) {
        (None, None) => None,
        (None, Some(tls)) => Some(AuthConfig::ssl(tls)),
        (Some(sasl), None) => Some(krafka_sasl(sasl)),
        (Some(sasl), Some(tls)) => Some(krafka_sasl(sasl).with_tls(tls)),
    }
}

fn krafka_sasl(sasl: &Sasl) -> AuthConfig {
    let password = sasl.password.expose_secret();
    match sasl.mechanism {
        SaslMechanism::Plain => AuthConfig::sasl_plain(&sasl.username, password),
        SaslMechanism::ScramSha256 => AuthConfig::sasl_scram_sha256(&sasl.username, password),
        SaslMechanism::ScramSha512 => AuthConfig::sasl_scram_sha512(&sasl.username, password),
    }
}

fn krafka_tls(tls: &Tls) -> KrafkaTlsConfig {
    let mut krafka_tls = if tls.insecure_skip_verify {
        KrafkaTlsConfig::insecure()
    } else {
        KrafkaTlsConfig::new()
    };

    if let Some(ca_cert) = &tls.ca_cert {
        krafka_tls = krafka_tls.with_ca_cert(ca_cert.to_string_lossy());
    }

    if let Some(client) = &tls.client {
        krafka_tls = krafka_tls
            .with_client_cert(client.cert.to_string_lossy(), client.key.to_string_lossy());
    }

    krafka_tls
}

#[cfg(test)]
mod tests;
