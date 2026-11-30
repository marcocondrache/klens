use super::*;
use crate::kafka::client::testing::Broker;
use crate::testing::yaml;

fn cluster(source: &str) -> config::Cluster {
    yaml(source)
}

fn tuning(connect_timeout: u64, request_timeout: u64) -> KafkaTuning {
    KafkaTuning {
        connect_timeout: Duration::from_secs(connect_timeout),
        request_timeout: Duration::from_secs(request_timeout),
        ..KafkaTuning::default()
    }
}

#[tokio::test]
async fn the_cluster_and_tuning_configure_the_shared_transport() {
    let broker = Broker::start().await;
    let cluster = cluster(&format!(
        "{{bootstrap_servers: ['{}'], client_id: custom-client}}",
        broker.bootstrap_servers()
    ));

    // Building succeeds only if request_timeout is raised to the connect timeout.
    Transport::connect(&Connector::new("local", &cluster, &tuning(30, 8)))
        .await
        .unwrap();
    assert!(
        broker
            .requests()
            .iter()
            .all(|request| request.client_id.as_deref() == Some("custom-client"))
    );
}

#[test]
fn the_request_timeout_is_raised_to_the_connect_timeout() {
    let timeouts = |tuning: KafkaTuning| {
        let connector = Connector::new(
            "local",
            &cluster("bootstrap_servers: [kafka:9092]"),
            &tuning,
        );
        (connector.connect_timeout, connector.request_timeout)
    };

    assert_eq!(
        timeouts(tuning(5, 20)),
        (Duration::from_secs(5), Duration::from_secs(20))
    );
    assert_eq!(
        timeouts(tuning(30, 10)),
        (Duration::from_secs(30), Duration::from_secs(30))
    );
}

#[test]
fn the_default_client_id_uses_the_cluster_name() {
    let connector = Connector::new(
        "local",
        &cluster("bootstrap_servers: [a:9092, b:9092]"),
        &KafkaTuning::default(),
    );

    assert_eq!(connector.client_id, "klens-local");
    assert_eq!(connector.bootstrap_servers, "a:9092,b:9092");
}

#[test]
fn a_cluster_without_tls_or_sasl_connects_in_plaintext() {
    let auth = krafka_auth(&cluster("bootstrap_servers: [kafka:9092]"));

    assert!(auth.is_none());
}

#[test]
fn a_tls_block_alone_connects_over_ssl() {
    let auth = krafka_auth(&cluster(
        "{bootstrap_servers: [kafka:9093], tls: {ca_cert: /etc/ca.pem}}",
    ))
    .expect("ssl auth");

    assert_eq!(auth.sasl_mechanism(), None);
    let tls = auth.tls_config().expect("tls config");
    assert_eq!(tls.ca_cert_path(), Some("/etc/ca.pem"));
    assert!(tls.verify_server_cert());
}

#[test]
fn a_sasl_block_alone_authenticates_in_plaintext() {
    let auth = krafka_auth(&cluster(
        "
            bootstrap_servers: [kafka:9092]
            sasl: {mechanism: PLAIN, username: admin, password: {value: secret}}
            ",
    ))
    .expect("sasl auth");

    assert_eq!(
        auth.sasl_mechanism(),
        Some(&krafka::auth::SaslMechanism::Plain)
    );
    assert!(auth.tls_config().is_none());
}

#[test]
fn sasl_and_tls_together_authenticate_over_ssl() {
    let auth = krafka_auth(&cluster(
        "
            bootstrap_servers: [broker:9092]
            tls:
              ca_cert: /etc/ca.pem
              client: {cert: /etc/client.pem, key: /etc/client.key}
              insecure_skip_verify: true
            sasl:
              mechanism: SCRAM-SHA-512
              username: admin
              password: {value: secret}
            ",
    ))
    .expect("sasl ssl auth");

    assert_eq!(
        auth.sasl_mechanism(),
        Some(&krafka::auth::SaslMechanism::ScramSha512)
    );
    let credentials = auth.scram_credentials().expect("scram credentials");
    assert_eq!(credentials.username, "admin");
    assert_eq!(credentials.password, "secret");

    let tls = auth.tls_config().expect("tls config");
    assert_eq!(tls.ca_cert_path(), Some("/etc/ca.pem"));
    assert_eq!(tls.client_cert_path(), Some("/etc/client.pem"));
    assert_eq!(tls.client_key_path(), Some("/etc/client.key"));
    assert!(!tls.verify_server_cert());
}
