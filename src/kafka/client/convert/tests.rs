use std::collections::BTreeMap;
use std::num::{NonZeroU8, NonZeroU16};

use krafka::Headers;

use super::*;
use crate::kafka::scan::RecordHeader;

#[test]
fn config_source_maps_kafka_describe_codes() {
    assert_eq!(ConfigSource::from_krafka(1), ConfigSource::DynamicTopic);
    assert_eq!(ConfigSource::from_krafka(2), ConfigSource::DynamicBroker);
    assert_eq!(
        ConfigSource::from_krafka(3),
        ConfigSource::DynamicDefaultBroker
    );
    assert_eq!(ConfigSource::from_krafka(4), ConfigSource::StaticBroker);
    assert_eq!(ConfigSource::from_krafka(5), ConfigSource::Default);
    assert_eq!(ConfigSource::from_krafka(0), ConfigSource::Default);
    assert_eq!(ConfigSource::from_krafka(6), ConfigSource::Default);
    assert_eq!(ConfigSource::from_krafka(-1), ConfigSource::Default);
}

#[test]
fn a_broker_scope_names_its_broker_and_the_cluster_default_names_none() {
    assert_eq!(
        BrokerScope::Broker(12).to_krafka(),
        ConfigResource::broker(12)
    );
    assert_eq!(BrokerScope::Cluster.to_krafka().name, "");
}

#[test]
fn committed_offsets_drop_unset_offsets_and_illegal_topic_names() {
    let at = |topic: &str| TopicPartition::new(topic, 1);

    assert_eq!(
        CommittedOffset::from_krafka(at("orders"), Some(0)),
        Some(CommittedOffset {
            topic: "orders".into(),
            partition: 1,
            offset: 0,
        })
    );
    assert_eq!(CommittedOffset::from_krafka(at("orders"), None), None);
    assert_eq!(CommittedOffset::from_krafka(at(""), Some(7)), None);
    assert_eq!(CommittedOffset::from_krafka(at("bad/name"), Some(7)), None);
}

#[test]
fn a_new_topic_leaves_unset_counts_to_the_broker() {
    let topic = NewTopic {
        name: "orders".into(),
        partitions: None,
        replication_factor: None,
        configs: [("cleanup.policy".into(), "compact".into())].into(),
    }
    .to_krafka()
    .expect("valid topic");

    assert_eq!(topic.name, "orders");
    assert_eq!((topic.num_partitions, topic.replication_factor), (-1, -1));
    assert_eq!(topic.configs["cleanup.policy"], "compact");
}

#[test]
fn a_new_topic_sends_the_counts_it_sets() {
    let topic = NewTopic {
        name: "orders".into(),
        partitions: NonZeroU16::new(6),
        replication_factor: NonZeroU8::new(3),
        configs: BTreeMap::new(),
    }
    .to_krafka()
    .expect("valid topic");

    assert_eq!((topic.num_partitions, topic.replication_factor), (6, 3));
    assert!(topic.configs.is_empty());
}

#[test]
fn a_new_record_keeps_a_null_value_null_and_sends_text_headers() {
    let record = NewRecord {
        topic: "orders".into(),
        partition: Some(2),
        key: Some(Bytes::from_static(b"order-1")),
        value: None,
        headers: vec![RecordHeader {
            key: "trace".into(),
            value: "abc".into(),
        }],
    }
    .to_krafka();

    assert_eq!(record.topic, "orders");
    assert_eq!(record.partition, Some(2));
    assert_eq!(record.key.as_deref(), Some(&b"order-1"[..]));
    assert!(record.is_tombstone());
    assert_eq!(
        record.headers,
        Headers::from_iter([("trace", Some(Bytes::from_static(b"abc")))])
    );
}

#[test]
fn a_broker_refusal_names_its_code_but_a_retriable_one_stays_a_client_error() {
    let refused = produce_refusal(KrafkaError::broker(ErrorCode::MessageTooLarge, "batch"));
    assert_eq!(
        refused.to_string(),
        "kafka refused the change: MessageTooLarge"
    );

    let retriable = produce_refusal(KrafkaError::broker(ErrorCode::NotEnoughReplicas, "batch"));
    assert!(matches!(retriable, KafkaError::Krafka(_)), "{retriable}");
}

#[test]
fn a_deletion_without_an_offset_reaches_the_high_watermark() {
    let deletion = RecordDeletion {
        topic: "orders".to_owned(),
        before: [(0, Some(42)), (1, None)].into(),
    };

    assert_eq!(
        deletion.to_krafka().collect::<HashMap<_, _>>(),
        HashMap::from([
            (TopicPartition::new("orders", 0), 42),
            (TopicPartition::new("orders", 1), -1)
        ])
    );
}

#[test]
fn a_config_edit_sets_values_and_deletes_resets() {
    let edit = ConfigEdit {
        set: [("retention.ms".to_owned(), "60000".to_owned())].into(),
        reset: ["cleanup.policy".to_owned()].into(),
    };

    assert_eq!(
        edit.to_krafka(),
        [
            ConfigOp::set("retention.ms", "60000"),
            ConfigOp::delete("cleanup.policy"),
        ]
    );
}

#[test]
fn a_refused_item_carries_the_broker_reason_but_a_timeout_stays_a_client_error() {
    let invalid = refused::<()>(Err(KrafkaError::broker(
        ErrorCode::InvalidConfig,
        "Invalid value -5 for configuration retention.ms",
    )))
    .unwrap_err();
    assert!(
        matches!(
            &invalid,
            KafkaError::Refused(Refusal {
                code: ErrorCode::InvalidConfig,
                reason: Some(reason),
            }) if reason.starts_with("Invalid value -5")
        ),
        "{invalid}"
    );

    let timeout = refused::<()>(Err(KrafkaError::timeout("CreateTopics"))).unwrap_err();
    assert!(matches!(timeout, KafkaError::Krafka(_)), "{timeout}");
}

#[test]
fn a_cluster_authorization_failure_denies_a_describe_but_any_other_code_fails_it() {
    let denied = unless_denied::<()>(Err(KrafkaError::broker(
        ErrorCode::ClusterAuthorizationFailed,
        "Request needs DESCRIBE permission.",
    )));
    assert!(matches!(denied, Ok(None)), "{denied:?}");

    let failed = unless_denied::<()>(Err(KrafkaError::broker(
        ErrorCode::UnknownServerError,
        "boom",
    )));
    assert!(
        matches!(&failed, Err(KafkaError::Admin(message)) if message == "boom"),
        "{failed:?}"
    );

    assert!(matches!(unless_denied(Ok(7)), Ok(Some(7))));
}
