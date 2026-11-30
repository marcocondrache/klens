use std::collections::BTreeMap;

use super::*;
use crate::kafka::group::MemberAssignment;
use crate::kafka::store::tables::Interner;
use crate::testing::{
    config_entry, group as group_snapshot, log_dir, offline_partition, offsets, partition, subject,
    topic, topology as build_topology, watermarks,
};

fn topology() -> Topology {
    build_topology(
        vec![topic(
            "orders",
            vec![
                partition(0, vec![1, 2], vec![1, 2]),
                partition(1, vec![1, 2], vec![1]),
            ],
        )],
        vec![group_snapshot("billing", "orders", vec![0, 1])],
    )
}

fn lanes(topology: &Topology) -> TopicLanes<'_> {
    TopicLanes {
        topology,
        watermarks: None,
        configs: None,
        log_dirs: None,
    }
}

fn marks() -> WatermarkTable {
    watermarks(&[("orders", 0, 20, 100), ("orders", 1, 0, 50)])
}

#[test]
fn a_topic_row_derives_counts_without_storing_them() {
    let topology = topology();
    let (name, topic) = topology.topics.iter().next().unwrap();

    let row = TopicRow::project(
        name,
        topic,
        TopicLanes {
            watermarks: Some(&marks()),
            ..lanes(&topology)
        },
        12.5,
    );

    assert_eq!(row.partition_count, 2);
    assert_eq!(row.replication_factor, 2);
    assert_eq!(row.retained_messages, 130, "80 retained + 50 retained");
    assert_eq!(row.produced_total, 150, "high watermarks alone");
    assert_eq!(row.group_count, 1);
    assert_eq!(row.rate, 12.5);
    assert!(row.under_replicated, "partition 1 has a shrunken isr");
}

#[test]
fn a_topic_with_no_watermarks_yet_reads_as_empty_rather_than_failing() {
    let topology = topology();
    let (name, topic) = topology.topics.iter().next().unwrap();

    let row = TopicRow::project(name, topic, lanes(&topology), 0.0);
    assert_eq!(row.retained_messages, 0);
    assert_eq!(
        row.cleanup_policy, None,
        "the cleanup policy is unknown before the configs lane fetches this topic"
    );
    assert_eq!(
        row.retention_ms, None,
        "retention is unknown before the configs lane fetches this topic"
    );

    let detail = TopicDetail::project(name, topic, lanes(&topology), 0.0);
    assert_eq!(detail.partitions.len(), 2);
    assert_eq!(detail.partitions[0].high_watermark, 0);
    assert_eq!(detail.retention_ms, None);
    assert_eq!(detail.cleanup_policy, None);
}

#[test]
fn topic_configs_fold_into_the_row() {
    let topology = topology();
    let (name, topic) = topology.topics.iter().next().unwrap();
    let configs = ConfigTable {
        topics: HashMap::from_iter([(
            Arc::from("orders"),
            Arc::from([
                config_entry("cleanup.policy", "compact"),
                config_entry("retention.ms", "604800000"),
            ]),
        )]),
    };

    let row = TopicRow::project(
        name,
        topic,
        TopicLanes {
            configs: Some(&configs),
            ..lanes(&topology)
        },
        0.0,
    );
    assert_eq!(row.cleanup_policy, Some(CleanupPolicy::Compact));
    assert_eq!(row.retention_ms, Some(604_800_000));

    let detail = TopicDetail::project(
        name,
        topic,
        TopicLanes {
            configs: Some(&configs),
            ..lanes(&topology)
        },
        4.0,
    );
    assert_eq!(detail.cleanup_policy, Some(CleanupPolicy::Compact));
    assert_eq!(detail.retention_ms, Some(604_800_000));
    assert_eq!(detail.rate, 4.0);
}

#[test]
fn topic_detail_carries_replicas_and_isr_per_partition() {
    let topology = topology();
    let (name, topic) = topology.topics.iter().next().unwrap();

    let detail = TopicDetail::project(
        name,
        topic,
        TopicLanes {
            watermarks: Some(&marks()),
            ..lanes(&topology)
        },
        12.5,
    );

    assert_eq!(detail.partitions[1].isr, vec![1]);
    assert_eq!(detail.partitions[1].replicas, vec![1, 2]);
    assert!(detail.partitions[1].under_replicated());
    assert_eq!(detail.retained_messages, 130);
    assert_eq!(detail.produced_total, 150);
}

#[test]
fn a_partition_is_offline_only_without_a_leader() {
    let topology = build_topology(
        vec![topic(
            "orders",
            vec![
                partition(0, vec![0], vec![0]),
                offline_partition(1, vec![0]),
            ],
        )],
        Vec::new(),
    );
    let (name, topic) = topology.topics.iter().next().unwrap();

    let detail = TopicDetail::project(name, topic, lanes(&topology), 0.0);

    assert!(!detail.partitions[0].offline(), "broker 0 leads it");
    assert!(detail.partitions[1].offline());
}

#[test]
fn lag_is_a_join_of_two_tables_never_a_broker_call() {
    let topology = topology();
    let (id, group) = topology.groups.iter().next().unwrap();

    let row = GroupRow::project(
        id,
        group,
        Some(&offsets(&[("orders", 0, 90), ("orders", 1, 20)])),
        Some(&marks()),
    );

    assert_eq!(row.total_lag, Some(40), "10 behind + 30 behind");
    assert!(row.lag_complete);
    assert_eq!(row.member_count, 1);
    assert_eq!(row.topic_names, vec!["orders"]);
}

#[test]
fn a_committed_offset_past_the_high_watermark_does_not_go_negative() {
    let topology = topology();
    let (id, group) = topology.groups.iter().next().unwrap();

    let row = GroupRow::project(
        id,
        group,
        Some(&offsets(&[("orders", 0, 500)])),
        Some(&marks()),
    );

    assert_eq!(
        row.total_lag,
        Some(0),
        "partition 0 clamps to 0, partition 1 never committed"
    );
}

#[test]
fn a_partition_with_no_watermark_flags_the_total_as_incomplete() {
    let topology = topology();
    let (id, group) = topology.groups.iter().next().unwrap();

    let row = GroupRow::project(
        id,
        group,
        Some(&offsets(&[("orders", 0, 90)])),
        Some(&watermarks(&[])),
    );

    assert_eq!(row.total_lag, Some(0));
    assert!(
        !row.lag_complete,
        "unknown partitions must not read as zero lag"
    );
}

#[test]
fn an_assigned_partition_that_never_committed_adds_no_lag() {
    let topology = topology();
    let (id, group) = topology.groups.iter().next().unwrap();
    let committed = offsets(&[("orders", 0, 90)]);

    let detail = GroupDetail::project(id, group, Some(&committed), Some(&marks()));

    assert_eq!(detail.total_lag, Some(10), "partition 0 alone");
    assert!(detail.lag_complete);
    assert_eq!(detail.offsets.len(), 2);
    assert_eq!(detail.offsets[1].current_offset, None);
    assert_eq!(detail.offsets[1].end_offset, Some(50));
    assert_eq!(detail.offsets[1].lag, None);
    assert_eq!(detail.offsets[1].member_id.as_deref(), Some("billing-m1"));
}

#[test]
fn assigned_partitions_are_incomplete_until_the_offsets_are_fetched() {
    let topology = topology();
    let (id, group) = topology.groups.iter().next().unwrap();

    let row = GroupRow::project(id, group, None, Some(&marks()));

    assert_eq!(row.total_lag, None);
    assert!(!row.lag_complete);
}

#[test]
fn topic_group_rows_carry_only_the_lag_on_that_topic() {
    let mut snapshot = group_snapshot("billing", "orders", vec![0]);
    snapshot.members[0].assignments.push(MemberAssignment {
        topic: "payments".into(),
        partitions: vec![0],
    });
    let topology = build_topology(
        vec![topic("orders", vec![partition(0, vec![1], vec![1])])],
        vec![snapshot],
    );
    let (id, group) = topology.groups.iter().next().unwrap();
    let marks = watermarks(&[("orders", 0, 0, 10), ("payments", 0, 0, 900)]);

    let fetched = offsets(&[("orders", 0, 4), ("payments", 0, 100)]);
    let row = TopicGroupRow::project(id, "orders", group, Some(&fetched), Some(&marks));
    assert_eq!(row.lag_on_topic, Some(6));
    assert_eq!(row.member_count, 1);
}

#[test]
fn broker_rows_count_replicas_and_leaders() {
    let topology = build_topology(
        vec![topic(
            "orders",
            vec![
                partition(0, vec![1], vec![1]),
                offline_partition(1, vec![1]),
            ],
        )],
        Vec::new(),
    );

    let rows = BrokerRow::all(&topology, None);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].partition_count, 2);
    assert_eq!(
        rows[0].leader_count, 1,
        "an offline partition has no leader"
    );
    assert!(!rows[0].controller);
    assert_eq!(
        rows[0].size_bytes, None,
        "no log dirs poll has reported yet"
    );
    assert!(rows[0].log_dirs.is_empty());
}

fn storage() -> LogDirTable {
    LogDirTable::assemble(
        vec![
            log_dir(1, "/data/a", &[("orders", 0, 300)]),
            log_dir(1, "/data/b", &[("orders", 1, 50)]),
            log_dir(2, "/data/a", &[("orders", 0, 280), ("orders", 1, 50)]),
        ],
        &mut Interner::default(),
    )
}

#[test]
fn broker_rows_sum_their_log_dirs() {
    let topology = topology();

    let rows = BrokerRow::all(&topology, Some(&storage()));

    assert_eq!(rows[0].size_bytes, Some(350));
    assert_eq!(rows[0].log_dirs.len(), 2);
    assert_eq!(rows[0].log_dirs[1].path, "/data/b");
}

#[test]
fn topic_sizes_count_one_replica_and_disk_counts_them_all() {
    let topology = topology();
    let (name, topic) = topology.topics.iter().next().unwrap();
    let storage = storage();

    let row = TopicRow::project(
        name,
        topic,
        TopicLanes {
            log_dirs: Some(&storage),
            ..lanes(&topology)
        },
        0.0,
    );
    assert_eq!(row.size_bytes, Some(350));

    let detail = TopicDetail::project(
        name,
        topic,
        TopicLanes {
            log_dirs: Some(&storage),
            ..lanes(&topology)
        },
        0.0,
    );
    assert_eq!(detail.size_bytes, Some(350));
    assert_eq!(detail.disk_bytes, Some(680));
    assert_eq!(detail.partitions[0].size_bytes, Some(300));
    assert_eq!(detail.partitions[1].size_bytes, Some(50));
}

#[test]
fn a_topic_the_log_dirs_omit_has_no_size() {
    let topology = topology();
    let (name, topic) = topology.topics.iter().next().unwrap();
    let storage = LogDirTable::default();

    let row = TopicRow::project(
        name,
        topic,
        TopicLanes {
            log_dirs: Some(&storage),
            ..lanes(&topology)
        },
        0.0,
    );
    let detail = TopicDetail::project(
        name,
        topic,
        TopicLanes {
            log_dirs: Some(&storage),
            ..lanes(&topology)
        },
        0.0,
    );

    assert_eq!(row.size_bytes, None);
    assert_eq!(detail.size_bytes, None);
    assert_eq!(detail.disk_bytes, None);
    assert_eq!(detail.partitions[0].size_bytes, None);
}

#[test]
fn a_subject_row_joins_the_latest_id_with_the_ids_learned_for_older_versions() {
    let subjects = SubjectTable::assemble(
        vec![subject("orders-value", 7, 3)],
        &mut Interner::default(),
    );
    let ids = SchemaIdTable {
        subjects: BTreeMap::from([(Arc::from("orders-value"), BTreeMap::from([(1, 5)]))]),
    };
    let ids_of = |rows: Vec<SubjectRow>| -> Vec<(i32, Option<i32>)> {
        rows[0]
            .versions
            .iter()
            .map(|entry| (entry.version, entry.id))
            .collect()
    };

    assert_eq!(
        ids_of(SubjectRow::all(&subjects, Some(&ids))),
        [(1, Some(5)), (2, None), (3, Some(7))]
    );
    assert_eq!(
        ids_of(SubjectRow::all(&subjects, None)),
        [(1, None), (2, None), (3, Some(7))],
        "the latest id comes with the subject list"
    );
}
