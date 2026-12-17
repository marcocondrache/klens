use std::collections::BTreeMap;
use std::num::NonZeroU16;

use krafka::error::ErrorCode;
use krafka::testing::ApiKey;
use krafka::testing::Control;

use super::testing::Broker;
use super::*;
use crate::kafka::error::Refusal;
use crate::kafka::group::MemberAssignment;
use crate::kafka::metadata::Watermarks;
use crate::kafka::model::{
    PartitionWindow, Record, RecordOrder, RecordQuery, SchemaType, TimestampRange,
};
use crate::kafka::registry::testing::FakeRegistry;
use crate::kafka::scan::plan::LogSpan;
use crate::kafka::scan::session::{PageRequest, scan_once};
use crate::kafka::session::watermarks;
use crate::kafka::store::SubjectTable;
use crate::testing::LogCapture;

fn window(partition: i32, start: i64, end: i64) -> PartitionWindow {
    PartitionWindow {
        partition,
        start,
        end,
    }
}

fn wanted(topic: &str, partitions: &[i32]) -> HashMap<String, Vec<i32>> {
    HashMap::from_iter([(topic.to_owned(), partitions.to_vec())])
}

fn offsets(records: &[Record]) -> Vec<i64> {
    records.iter().map(|record| record.offset).collect()
}

fn committed(topic: &str, partition: i32, offset: i64) -> CommittedOffset {
    CommittedOffset {
        topic: topic.to_owned(),
        partition,
        offset,
    }
}

async fn commit(client: &KafkaClient, group: &str, topic: &str, offset: i64) {
    client
        .alter_group_offsets(group, &[committed(topic, 0, offset)])
        .await
        .expect("commit");
}

async fn close(client: KafkaClient) {
    let transport = client.transport().await.expect("kafka link");
    transport.admin.close().await.expect("close admin");
}

#[tokio::test]
async fn a_cluster_that_was_down_is_read_once_it_answers() {
    let broker = Broker::start().await;
    broker.crash(0);
    let client = KafkaClient::new("test", &broker.config(), &Tuning::default()).unwrap();
    client.metadata().await.expect_err("no broker answers");

    broker.restart(0);

    client.metadata().await.expect("a later call connects");
}

#[tokio::test]
async fn connecting_does_not_warn_about_the_connection_memory_ceiling() {
    let logs = LogCapture::at(tracing::Level::WARN);

    let broker = Broker::start().await;
    broker.client().await.metadata().await.expect("metadata");

    logs.assert_lacks("memory ceiling");
}

#[tokio::test]
async fn admin_calls_do_not_warn_about_missing_close() {
    let logs = LogCapture::at(tracing::Level::WARN);

    let broker = Broker::orders(1).await;
    let client = broker.client().await;
    watermarks(&client, &wanted("orders", &[0]))
        .await
        .expect("watermarks");
    watermarks(&client, &wanted("orders", &[0]))
        .await
        .expect("second watermarks");

    logs.assert_lacks("AdminClient dropped without close");
}

#[tokio::test]
async fn empty_partitions_skip_kafka() {
    let broker = Broker::start().await;
    let client = broker.client().await;
    broker.clear_requests();

    let offsets = client.committed_offsets("unused", Some(&[])).await.unwrap();
    assert!(offsets.is_empty());
    assert!(
        client
            .low_watermarks(&HashMap::new())
            .await
            .unwrap()
            .found()
            .is_empty()
    );
    assert!(
        client
            .high_watermarks(&HashMap::new())
            .await
            .unwrap()
            .found()
            .is_empty()
    );
    assert!(
        client
            .offsets_for_times("orders", &[], 0)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(broker.requests().is_empty());
}

#[tokio::test]
async fn broker_io_is_bounded_by_the_configured_request_timeout() {
    let broker = Broker::start().await;
    let mut tuning = Tuning::default();
    // Above krafka's 100 ms backoff between metadata fetches, so the
    // fetch after the one at connect is sent before the deadline.
    tuning.kafka.request_timeout = Duration::from_millis(500);
    tuning.kafka.connect_timeout = Duration::from_millis(500);
    let client = broker.client_with(&tuning).await;
    broker.clear_requests();
    broker.on(ApiKey::Metadata, |_| Control::Silence);

    let error = tokio::time::timeout(Duration::from_secs(2), client.metadata())
        .await
        .expect("krafka must bound the request without an adapter timeout")
        .unwrap_err();

    assert!(matches!(error, KafkaError::Krafka(_)), "{error:?}");
    assert!(broker.request_count(ApiKey::Metadata) > 0, "{error:?}");
    close(client).await;
}

#[tokio::test]
async fn a_broker_that_does_not_serve_an_admin_api_fails_that_call() {
    let broker = Broker::start().await;
    for api in [
        ApiKey::ListGroups,
        ApiKey::DescribeConfigs,
        ApiKey::DescribeLogDirs,
        ApiKey::DescribeClientQuotas,
        ApiKey::DescribeUserScramCredentials,
    ] {
        broker.withdraw(api);
    }
    let client = broker.client().await;
    client.metadata().await.expect("metadata");

    for (api, error) in [
        ("ListGroups", client.groups().await.err()),
        (
            "DescribeConfigs",
            client.topic_configs(&["orders"]).await.err(),
        ),
        ("DescribeLogDirs", client.log_dirs().await.err()),
        ("DescribeClientQuotas", client.client_quotas().await.err()),
        (
            "DescribeUserScramCredentials",
            client.scram_users().await.err(),
        ),
    ] {
        assert!(
            matches!(error, Some(KafkaError::Krafka(_))),
            "{api}: {error:?}"
        );
    }
}

#[tokio::test]
async fn metadata_reads_topics_and_partitions_from_broker() {
    let broker = Broker::start().await;
    broker.topic("orders", 2);

    let meta = broker.client().await.metadata().await.expect("metadata");

    let topic = meta.topic("orders").expect("orders topic");
    assert_eq!(
        topic
            .partitions
            .iter()
            .map(|partition| partition.id)
            .collect::<Vec<_>>(),
        vec![0, 1]
    );
    assert!(!topic.internal);
}

#[tokio::test]
async fn metadata_reads_the_rack_each_broker_advertises() {
    let broker = Broker::start().await;
    broker.set_broker_rack(0, Some("eu-west-1a"));

    let meta = broker.client().await.metadata().await.expect("metadata");

    let racks: Vec<_> = meta
        .brokers
        .iter()
        .map(|meta| (meta.id, meta.rack.as_deref()))
        .collect();
    assert_eq!(racks, [(0, Some("eu-west-1a"))]);
}

#[tokio::test]
async fn metadata_costs_kafka_a_single_metadata_request() {
    let broker = Broker::start().await;
    // Unadvertised, krafka would refuse DescribeCluster before sending it,
    // and the request log could not show a poll that asked for it.
    broker.set_api_versions(ApiKey::DescribeCluster, 0, 1);
    let client = broker.client().await;
    broker.clear_requests();

    client.metadata().await.expect("metadata");

    let apis: Vec<ApiKey> = broker
        .requests()
        .iter()
        .map(|request| request.api_key)
        .collect();
    assert_eq!(apis, [ApiKey::Metadata]);
}

#[tokio::test]
async fn a_topic_name_kafka_would_reject_has_no_time_offsets() {
    let broker = Broker::start().await;
    let client = broker.client().await;

    let offsets = client
        .offsets_for_times("orders/eu", &[0], 0)
        .await
        .expect("time offsets");

    assert!(offsets.is_empty());
}

#[tokio::test]
async fn client_reads_watermarks_and_time_offsets() {
    let broker = Broker::orders(1).await;
    let client = broker.client().await;

    let marks = watermarks(&client, &wanted("orders", &[0]))
        .await
        .expect("watermarks");
    assert_eq!(marks["orders"][&0], Watermarks { low: 0, high: 1 });

    let offsets = client
        .offsets_for_times("orders", &[0], 0)
        .await
        .expect("time offsets");
    assert_eq!(offsets.get(&0), Some(&Some(0)));
}

#[tokio::test]
async fn a_time_past_the_last_record_has_no_offset() {
    let broker = Broker::orders(1).await;
    let mut tuning = Tuning::default();
    // krafka retries its own "no offset" answer until the deadline.
    tuning.kafka.request_timeout = Duration::from_millis(500);
    tuning.kafka.connect_timeout = Duration::from_millis(500);
    let client = broker.client_with(&tuning).await;

    let offsets = client
        .offsets_for_times("orders", &[0], i64::MAX / 2)
        .await
        .expect("time offsets");

    assert_eq!(offsets, HashMap::from_iter([(0, None)]));
}

#[tokio::test]
async fn low_and_high_watermarks_list_one_end_each() {
    let broker = Broker::start().await;
    broker.topic("orders", 2);
    broker.with_state(|state| {
        for (id, low, high) in [(0, 1, 5), (1, 0, 2)] {
            let partition = state.partition_mut("orders", id).expect("partition");
            partition.log_start_offset = low;
            partition.next_offset = high;
        }
    });
    let client = broker.client().await;
    client.metadata().await.expect("metadata");
    let both = wanted("orders", &[0, 1]);

    broker.clear_requests();
    let lows = client
        .low_watermarks(&both)
        .await
        .expect("low watermarks")
        .found();
    assert_eq!(broker.request_count(ApiKey::ListOffsets), 1);

    broker.clear_requests();
    let highs = client
        .high_watermarks(&both)
        .await
        .expect("high watermarks")
        .found();
    assert_eq!(broker.request_count(ApiKey::ListOffsets), 1);
    assert_eq!(lows["orders"], HashMap::from_iter([(0, 1), (1, 0)]));
    assert_eq!(highs["orders"], HashMap::from_iter([(0, 5), (1, 2)]));
}

#[tokio::test]
async fn an_illegal_topic_name_does_not_fail_the_other_watermarks() {
    let broker = Broker::orders(1).await;
    let client = broker.client().await;
    let mut topics = wanted("orders", &[0]);
    topics.insert(String::new(), vec![0]);

    let marks = watermarks(&client, &topics).await.expect("watermarks");
    assert_eq!(marks["orders"][&0], Watermarks { low: 0, high: 1 });
    assert!(!marks.contains_key(""));

    broker.clear_requests();
    assert!(
        client
            .low_watermarks(&wanted("", &[0]))
            .await
            .unwrap()
            .found()
            .is_empty()
    );
    assert!(
        client
            .high_watermarks(&wanted("", &[0]))
            .await
            .unwrap()
            .found()
            .is_empty()
    );
    assert!(
        client
            .committed_offsets("unused", Some(&[("", 0)]))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(broker.requests().is_empty());
}

#[tokio::test]
async fn client_reads_records() {
    let broker = Broker::orders(1).await;
    let client = broker.client().await;

    let records = scan_once(
        &client,
        "orders",
        &[window(0, 0, 1)],
        10,
        RecordOrder::Oldest,
    )
    .await
    .expect("records");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].offset, 0);
    assert_eq!(records[0].value.as_deref(), Some("hello"));
    assert_eq!(records[0].key.as_deref(), Some("k"));

    let past_high = scan_once(
        &client,
        "orders",
        &[window(0, 5, 10)],
        10,
        RecordOrder::Oldest,
    )
    .await
    .expect("empty past high watermark");
    assert!(past_high.is_empty());
}

#[tokio::test]
async fn consecutive_scans_reuse_a_consumer_without_looking_offsets_up() {
    let broker = Broker::orders(4).await;
    let client = broker.client().await;
    let pass = async |start: i64, end: i64| {
        scan_once(
            &client,
            "orders",
            &[window(0, start, end)],
            10,
            RecordOrder::Oldest,
        )
        .await
    };

    let first = pass(2, 4).await.expect("first pass");
    let second = pass(0, 2).await.expect("second pass");

    assert_eq!(offsets(&first), [2, 3]);
    assert_eq!(offsets(&second), [0, 1]);
    assert_eq!(
        broker.request_count(ApiKey::ListOffsets),
        0,
        "a window start is known before the consumer exists"
    );
    assert_eq!(broker.request_count(ApiKey::JoinGroup), 0);

    let (first, second) =
        tokio::try_join!(pass(0, 2), pass(2, 4)).expect("independent concurrent scans");
    assert_eq!(offsets(&first), [0, 1]);
    assert_eq!(offsets(&second), [2, 3]);
}

#[tokio::test]
async fn scan_drains_prefetched_records_before_completing() {
    let broker = Broker::orders(550).await;
    let client = broker.client().await;

    let records = scan_once(
        &client,
        "orders",
        &[window(0, 0, 550)],
        550,
        RecordOrder::Oldest,
    )
    .await
    .unwrap();

    assert_eq!(offsets(&records), (0..550).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_round_trip_slower_than_the_poll_max_wait_still_delivers() {
    let broker = Broker::orders(2).await;
    let client = broker.client().await;
    let slow = client.scan_poll_wait * 3;
    broker.on(ApiKey::Fetch, move |_| Control::Delay(slow));

    let records = scan_once(
        &client,
        "orders",
        &[window(0, 0, 2)],
        2,
        RecordOrder::Oldest,
    )
    .await
    .expect("a slow round trip is not a timeout");

    assert_eq!(offsets(&records), [0, 1]);
}

#[tokio::test]
async fn record_deadline_bounds_broker_io() {
    let broker = Broker::orders(1).await;
    let mut client = broker.client().await;
    broker.on(ApiKey::Fetch, |_| Control::Silence);
    client.consume_timeout = Duration::from_millis(50);

    let error = tokio::time::timeout(
        Duration::from_secs(2),
        scan_once(
            &client,
            "orders",
            &[window(0, 0, 1)],
            1,
            RecordOrder::Oldest,
        ),
    )
    .await
    .expect("broker I/O must honor the scan deadline")
    .unwrap_err();

    assert!(matches!(error, KafkaError::Timeout));
}

#[tokio::test]
async fn altered_group_offsets_read_back_per_topic() {
    let broker = Broker::start().await;
    broker.topic("orders", 2);
    broker.topic("payments", 1);
    let client = broker.client().await;
    let offsets = [
        committed("orders", 0, 4),
        committed("orders", 1, 7),
        committed("payments", 0, 2),
    ];

    client
        .alter_group_offsets("billing", &offsets)
        .await
        .expect("offset commit");

    let mut read = client
        .committed_offsets("billing", None)
        .await
        .expect("offset fetch");
    read.sort_by(|left, right| (&left.topic, left.partition).cmp(&(&right.topic, right.partition)));
    assert_eq!(read, offsets);
}

#[tokio::test]
async fn a_refused_offset_commit_carries_the_broker_error() {
    let broker = Broker::orders(1).await;
    let client = broker.client().await;
    broker.on(ApiKey::OffsetCommit, |_| {
        Control::Error(ErrorCode::UnknownMemberId)
    });

    let error = client
        .alter_group_offsets("billing", &[committed("orders", 0, 1)])
        .await
        .unwrap_err();

    assert!(
        matches!(
            &error,
            KafkaError::Refused(Refusal {
                code: ErrorCode::UnknownMemberId,
                ..
            })
        ),
        "{error}"
    );
}

#[tokio::test]
async fn committed_offsets_come_back_from_a_broker_that_offers_offset_fetch_v10() {
    let broker = Broker::orders(1).await;
    // Kafka 4 offers v10, which names topics by id instead of by name.
    broker.set_api_versions(ApiKey::OffsetFetch, 5, 10);
    broker.set_api_versions(ApiKey::OffsetCommit, 7, 10);
    let client = broker.client().await;
    commit(&client, "orders-group", "orders", 1).await;

    for partitions in [None, Some(&[("orders", 0)][..])] {
        let fetched = client
            .committed_offsets("orders-group", partitions)
            .await
            .expect("offset fetch");

        assert_eq!(fetched, vec![committed("orders", 0, 1)], "{partitions:?}");
    }
}

#[tokio::test]
async fn lists_committed_offsets_with_and_without_a_partition_filter() {
    let broker = Broker::orders(1).await;
    let client = broker.client().await;
    commit(&client, "orders-group", "orders", 1).await;
    let committed = vec![committed("orders", 0, 1)];

    let filtered = client
        .committed_offsets("orders-group", Some(&[("orders", 0)]))
        .await
        .expect("offset fetch");
    let every = client
        .committed_offsets("orders-group", None)
        .await
        .expect("offset fetch");

    assert_eq!(filtered, committed);
    assert_eq!(every, committed);
}

#[tokio::test]
async fn describes_classic_group_member_assignments() {
    let broker = Broker::start().await;
    broker.topic("orders", 2);
    let consumer = broker
        .kafka()
        .request_timeout(Duration::from_secs(2))
        .connect_timeout(Duration::from_secs(2))
        .connect()
        .await
        .expect("kafka")
        .consumer("orders-group")
        .build()
        .await
        .expect("consumer");
    consumer.subscribe(["orders"]).await.expect("subscribe");
    let consumer = Arc::new(consumer);
    let polling = tokio::spawn({
        let consumer = Arc::clone(&consumer);
        async move {
            loop {
                let _ = consumer.poll(Duration::from_millis(100)).await;
            }
        }
    });
    assert!(
        broker
            .wait_for_requests(ApiKey::SyncGroup, 1, Duration::from_secs(15))
            .await,
        "the consumer must finish join and sync before describe"
    );

    let described = broker
        .client()
        .await
        .transport()
        .await
        .expect("kafka link")
        .admin
        .describe_consumer_groups(["orders-group"], DescribeConsumerGroupsOptions::default())
        .await
        .expect("describe group");
    let group = snapshots_from_descriptions(described)
        .into_iter()
        .find(|group| group.id == "orders-group")
        .expect("orders-group");

    assert_eq!(
        group.members[0].assignments,
        vec![MemberAssignment {
            topic: "orders".into(),
            partitions: vec![0, 1],
        }]
    );
    polling.abort();
    consumer.close().await.expect("close consumer");
}

#[tokio::test]
async fn a_group_deleted_before_its_describe_is_dropped() {
    let broker = Broker::start().await;

    let described = broker
        .client()
        .await
        .transport()
        .await
        .expect("kafka link")
        .admin
        .describe_consumer_groups(["retired"], DescribeConsumerGroupsOptions::default())
        .await
        .expect("describe group");

    assert_eq!(snapshots_from_descriptions(described), []);
}

#[tokio::test]
async fn eight_groups_share_one_client() {
    let broker = Broker::orders(1).await;
    let client = Arc::new(broker.client().await);
    for index in 0..8 {
        commit(&client, &format!("g{index}"), "orders", 1).await;
    }

    let fetches = (0..8).map(|index| {
        let client = Arc::clone(&client);
        async move {
            client
                .committed_offsets(&format!("g{index}"), Some(&[("orders", 0)]))
                .await
        }
    });
    let results = futures::future::join_all(fetches).await;

    for result in results {
        assert_eq!(result.expect("offset fetch")[0].offset, 1);
    }
}

#[tokio::test]
async fn create_topic_creates_it_once() {
    let broker = Broker::start().await;
    let client = broker.client().await;
    let topic = NewTopic {
        name: "orders".into(),
        partitions: NonZeroU16::new(3),
        replication_factor: None,
        configs: BTreeMap::new(),
    };

    client.create_topic(&topic).await.expect("created");
    let created = client.topic_metadata("orders").await.unwrap();
    assert_eq!(created.partitions.len(), 3);

    let error = client.create_topic(&topic).await.unwrap_err();
    assert!(
        matches!(
            &error,
            KafkaError::Refused(Refusal {
                code: ErrorCode::TopicAlreadyExists,
                ..
            })
        ),
        "{error}"
    );
}

#[tokio::test]
async fn delete_topic_deletes_it_once() {
    let broker = Broker::start().await;
    broker.topic("orders", 2);
    let client = broker.client().await;

    client.delete_topic("orders").await.expect("deleted");
    assert!(!broker.with_state(|state| state.topics.contains_key("orders")));

    let error = client.delete_topic("orders").await.unwrap_err();
    assert!(matches!(error, KafkaError::Refused(_)), "{error}");
}

#[tokio::test]
async fn produce_reports_where_kafka_stored_each_record() {
    let broker = Broker::start().await;
    broker.topic("orders", 2);
    let client = broker.client().await;
    let record = NewRecord {
        topic: "orders".to_owned(),
        partition: Some(1),
        key: None,
        value: Some(bytes::Bytes::from_static(b"hello")),
        headers: Vec::new(),
    };

    let first = client.produce(&record).await.expect("first");
    let second = client.produce(&record).await.expect("second");

    assert_eq!(
        first,
        ProducedRecord {
            partition: 1,
            offset: 0
        }
    );
    assert_eq!(
        second,
        ProducedRecord {
            partition: 1,
            offset: 1
        }
    );
}

#[tokio::test]
async fn a_produce_retried_after_its_append_is_stored_once() {
    let broker = Broker::start().await;
    broker.topic("orders", 1);
    let client = broker.client().await;
    let logs = LogCapture::at(tracing::Level::WARN);
    broker.on_once(ApiKey::Produce, |_| {
        Control::ApplyThen(Box::new(Control::Error(
            ErrorCode::NotEnoughReplicasAfterAppend,
        )))
    });
    let record = NewRecord {
        topic: "orders".to_owned(),
        partition: Some(0),
        key: None,
        value: None,
        headers: Vec::new(),
    };

    client.produce(&record).await.expect("retried produce");

    assert_eq!(broker.request_count(ApiKey::Produce), 2);
    assert_eq!(broker.all_records("orders").expect("records").len(), 1);
    logs.assert_lacks("delivery_timeout is shorter");
}

#[tokio::test]
async fn a_finished_partition_read_ahead_does_not_starve_the_others() {
    let broker = Broker::start().await;
    broker.topic("orders", 2);
    broker.produce_to_each("orders", 2, 2_000).await;
    let client = broker.client().await;
    let watermarks: HashMap<i32, Watermarks> = (0..2)
        .map(|partition| {
            (
                partition,
                Watermarks {
                    low: 0,
                    high: 2_000,
                },
            )
        })
        .collect();
    let query = RecordQuery {
        topic: "orders".into(),
        partitions: vec![0, 1],
        filter: None,
        timestamps: TimestampRange::UNBOUNDED,
        limit: 50,
        order: RecordOrder::Oldest,
        cursor: None,
        schema_id: None,
    };

    let request = PageRequest::new(query, Tuning::default().records).expect("request");
    let span = LogSpan::new(vec![0, 1], watermarks);

    let started = std::time::Instant::now();
    let page = request.fetch(&client, &span).await.expect("page");

    assert!(
        page.complete,
        "a full buffer of a paused partition must not stop the others being fetched"
    );
    assert!(started.elapsed() < client.consume_timeout / 2);
    assert_eq!(page.records.len(), 50);
}

fn order_schema() -> NewSchema {
    NewSchema {
        subject: "orders-value".to_owned(),
        schema_type: SchemaType::Avro,
        schema: r#""string""#.to_owned(),
        references: Vec::new(),
    }
}

#[tokio::test]
async fn a_schema_registers_through_the_clusters_registry() {
    let broker = Broker::start().await;
    let registry = FakeRegistry::start().await;
    let client = broker.client_with_registry(&registry).await;

    assert!(client.has_schema_registry());
    let registered = client.register_schema(&order_schema()).await.unwrap();

    assert_eq!(registered.version, 1);
    let subjects = client
        .schema_subjects(&SubjectTable::default())
        .await
        .unwrap();
    assert_eq!(subjects[0].subject, "orders-value");
}

#[tokio::test]
async fn a_schema_deletes_through_the_clusters_registry() {
    let broker = Broker::start().await;
    let registry = FakeRegistry::start().await;
    let client = broker.client_with_registry(&registry).await;
    client.register_schema(&order_schema()).await.unwrap();

    client
        .delete_schema(&SchemaDeletion {
            subject: "orders-value".to_owned(),
            version: None,
            permanent: false,
        })
        .await
        .unwrap();

    assert!(
        client
            .schema_subjects(&SubjectTable::default())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn a_compatibility_level_sets_through_the_clusters_registry() {
    let broker = Broker::start().await;
    let registry = FakeRegistry::start().await;
    let client = broker.client_with_registry(&registry).await;
    client.register_schema(&order_schema()).await.unwrap();

    client
        .set_compatibility("orders-value", SchemaCompatibility::FullTransitive)
        .await
        .unwrap();

    let subjects = client
        .schema_subjects(&SubjectTable::default())
        .await
        .unwrap();
    assert_eq!(
        subjects[0].compatibility,
        SchemaCompatibility::FullTransitive
    );
}

#[tokio::test]
async fn a_payload_encodes_with_the_clusters_registry() {
    let broker = Broker::start().await;
    let registry = FakeRegistry::start().await;
    let client = broker.client_with_registry(&registry).await;
    let registered = client.register_schema(&order_schema()).await.unwrap();

    let encoded = client
        .encode_payload(registered.id, r#""abc""#)
        .await
        .unwrap();

    let id = u8::try_from(registered.id).unwrap();
    assert_eq!(encoded, [0, 0, 0, 0, id, 6, b'a', b'b', b'c'].as_slice());
}

#[tokio::test]
async fn version_ids_read_through_the_clusters_registry() {
    let broker = Broker::start().await;
    let registry = FakeRegistry::start().await;
    let client = broker.client_with_registry(&registry).await;
    let registered = client.register_schema(&order_schema()).await.unwrap();

    let ids = client
        .schema_version_ids(&[(Arc::from("orders-value"), 1)])
        .await
        .unwrap();

    assert_eq!(ids.len(), 1);
    assert_eq!(&*ids[0].0, "orders-value");
    assert_eq!(ids[0].1.id, registered.id);
}

#[tokio::test]
async fn a_cluster_without_a_registry_knows_no_version_ids() {
    let client = Broker::start().await.client().await;

    let ids = client
        .schema_version_ids(&[(Arc::from("orders-value"), 1)])
        .await
        .unwrap();

    assert!(ids.is_empty());
}

#[tokio::test]
async fn a_cluster_without_a_registry_changes_no_schema() {
    let client = Broker::start().await.client().await;
    let deletion = SchemaDeletion {
        subject: "orders-value".to_owned(),
        version: None,
        permanent: false,
    };

    assert!(!client.has_schema_registry());
    let errors = [
        client.register_schema(&order_schema()).await.unwrap_err(),
        client.delete_schema(&deletion).await.unwrap_err(),
        client
            .set_compatibility("orders-value", SchemaCompatibility::Full)
            .await
            .unwrap_err(),
        client.encode_payload(1, r#""abc""#).await.unwrap_err(),
    ];

    for error in errors {
        assert!(
            matches!(&error, KafkaError::NoSchemaRegistry(cluster) if cluster == "test"),
            "{error:?}"
        );
    }
}
