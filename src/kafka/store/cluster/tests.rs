use std::sync::Arc;

use super::*;
use foldhash::HashMap;

use crate::testing::{group, offsets, partition, topic, topology, watermarks};

fn seeded() -> ClusterStore {
    let store = ClusterStore::named("local");
    let topology = topology(
        vec![
            topic("orders", vec![partition(0, vec![1], vec![1])]),
            topic("payments", vec![partition(0, vec![1], vec![1])]),
        ],
        vec![group("billing", "orders", vec![0])],
    );
    let orders = topology.intern_topic("orders");
    store.topology.commit(Arc::new(topology));
    store
        .watermarks
        .commit(Arc::new(watermarks(&[("orders", 0, 10, 60)])));
    store.offsets.commit(Arc::new(OffsetTable {
        groups: HashMap::from_iter([(
            Arc::from("billing"),
            Arc::new(offsets(&[("orders", 0, 45)])),
        )]),
    }));
    store.rates.set(&orders, 7.5);
    store
}

#[tokio::test]
async fn an_empty_store_is_not_ready_and_projects_nothing() {
    let store = ClusterStore::named("local");

    assert!(!store.ready());
    assert!(store.topic_rows().is_empty());
    assert!(store.group_rows().is_empty());
    assert!(store.broker_rows().is_empty());
    assert!(store.subject_rows().is_empty());
    assert!(store.topic_detail("orders").is_none());
    assert!(store.group_detail("billing").is_none());
    assert!(store.topic_groups("orders").is_empty());
    assert!(store.topic_configs("orders").is_none());
    assert!(store.search("orders").await.is_empty());

    let health = store.health();
    assert_eq!(health.topic_count, 0);
    assert!(!health.topology.healthy());
}

#[test]
fn rows_join_across_lanes() {
    let store = seeded();

    let rows = store.topic_rows();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].name.as_ref(), "orders");
    assert_eq!(rows[0].retained_messages, 50);
    assert_eq!(rows[0].rate, 7.5);
    assert_eq!(rows[0].group_count, 1);

    let orders = store.topic_detail("orders").expect("orders exists");
    assert_eq!(orders.rate, 7.5);
    assert_eq!(
        orders.retention_ms, None,
        "retention is unknown before the configs lane fetches this topic"
    );
    assert_eq!(orders.cleanup_policy, None);
    assert_eq!(rows[1].name.as_ref(), "payments");
    assert_eq!(rows[1].rate, 0.0, "a topic with no samples reads as idle");

    let groups = store.group_rows();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].total_lag, Some(15));
    assert!(groups[0].lag_complete);
}

#[test]
fn a_read_sees_each_lane_at_whatever_version_it_is_on() {
    let store = seeded();
    store.watermarks.commit(Arc::new(watermarks(&[])));

    let row = store.topic_row("orders").expect("orders exists");
    assert_eq!(row.retained_messages, 0, "the newer watermark table wins");
    assert_eq!(row.partition_count, 1, "topology is unaffected");
}

#[test]
fn a_topic_missing_from_one_lane_does_not_break_the_join() {
    let store = seeded();

    let payments = store.topic_detail("payments").expect("payments exists");
    assert_eq!(payments.partitions[0].high_watermark, 0);
    assert_eq!(payments.retained_messages, 0);
    assert_eq!(payments.group_count, 0);
}

#[test]
fn health_reports_every_lane_independently() {
    let store = seeded();
    store.subjects.record_poll(
        std::time::Duration::from_millis(9),
        Some("registry down".into()),
    );
    store.quotas.record_poll(
        std::time::Duration::from_millis(4),
        Some("quotas unsupported".into()),
    );
    store.scram_users.record_poll(
        std::time::Duration::from_millis(3),
        Some("scram unsupported".into()),
    );

    let health = store.health();
    assert_eq!(health.topic_count, 2);
    assert_eq!(health.partition_count, 2);
    assert_eq!(health.group_count, 1);
    assert_eq!(health.broker_count, 1);
    assert_eq!(health.subject_count, 0);
    assert!(health.topology.healthy());
    assert_eq!(health.subjects.last_error.as_deref(), Some("registry down"));
    assert_eq!(
        health.quotas.last_error.as_deref(),
        Some("quotas unsupported")
    );
    assert_eq!(
        health.scram_users.last_error.as_deref(),
        Some("scram unsupported")
    );
}
