use super::*;
use foldhash::HashMap;

use crate::kafka::group::GroupState;
use crate::kafka::topic_config::ConfigEntry;
use crate::testing::{config_entry, group, log_dir, partition, subject, topic, topology};

fn configs<const N: usize>(entries: [(&str, &str); N]) -> ConfigTable {
    ConfigTable {
        topics: entries
            .into_iter()
            .map(|(name, policy)| {
                (
                    Arc::from(name),
                    Arc::from([config_entry("cleanup.policy", policy)]),
                )
            })
            .collect::<HashMap<Arc<str>, Arc<[ConfigEntry]>>>(),
    }
}

#[test]
fn an_unchanged_table_produces_no_delta() {
    let table = topology(
        vec![topic("orders", vec![partition(0, vec![1], vec![1])])],
        vec![group("billing", "orders", vec![0])],
    );
    assert_eq!(TopologyDelta::between(Some(&table), &table), None);
}

#[test]
fn the_first_commit_reports_everything_as_added() {
    let table = topology(
        vec![topic("orders", vec![partition(0, vec![1], vec![1])])],
        vec![group("billing", "orders", vec![0])],
    );

    let delta = TopologyDelta::between(None, &table).expect("first commit is a change");
    assert_eq!(delta.added_topics, [Arc::from("orders")]);
    assert_eq!(delta.added_groups, [Arc::from("billing")]);
    assert!(delta.brokers_changed);
}

#[test]
fn topology_diff_separates_adds_removes_and_edits() {
    let previous = topology(
        vec![
            topic("orders", vec![partition(0, vec![1], vec![1])]),
            topic("payments", vec![partition(0, vec![1], vec![1])]),
        ],
        vec![group("billing", "orders", vec![0])],
    );
    let next = topology(
        vec![
            topic(
                "orders",
                vec![
                    partition(0, vec![1], vec![1]),
                    partition(1, vec![1], vec![1]),
                ],
            ),
            topic("shipments", vec![partition(0, vec![1], vec![1])]),
        ],
        vec![group("billing", "orders", vec![0, 1])],
    );

    let delta = TopologyDelta::between(Some(&previous), &next).expect("topology moved");
    assert_eq!(delta.added_topics, [Arc::from("shipments")]);
    assert_eq!(delta.removed_topics, [Arc::from("payments")]);
    assert_eq!(delta.changed_topics, [Arc::from("orders")]);
    assert_eq!(delta.changed_groups, [Arc::from("billing")]);
    assert!(delta.added_groups.is_empty());
    assert!(!delta.brokers_changed);
    assert!(delta.touches_topic("orders"));
    assert!(delta.touches_group("billing"));
    assert!(!delta.touches_topic("unrelated"));
}

#[test]
fn a_group_state_change_is_a_group_change() {
    let topics = vec![topic("orders", vec![partition(0, vec![1], vec![1])])];
    let previous = topology(topics.clone(), vec![group("billing", "orders", vec![0])]);
    let mut rebalancing = group("billing", "orders", vec![0]);
    rebalancing.state = GroupState::PreparingRebalance;
    let next = topology(topics, vec![rebalancing]);

    let delta = TopologyDelta::between(Some(&previous), &next).expect("group state moved");
    assert_eq!(delta.changed_groups, [Arc::from("billing")]);
    assert!(delta.changed_topics.is_empty());
}

#[test]
fn a_shrunken_isr_is_a_topic_change() {
    let previous = topology(
        vec![topic("orders", vec![partition(0, vec![1, 2], vec![1, 2])])],
        Vec::new(),
    );
    let next = topology(
        vec![topic("orders", vec![partition(0, vec![1, 2], vec![1])])],
        Vec::new(),
    );

    let delta = TopologyDelta::between(Some(&previous), &next).expect("isr moved");
    assert_eq!(delta.changed_topics, [Arc::from("orders")]);
}

#[test]
fn config_diff_lists_only_the_topics_that_moved() {
    let previous = configs([("orders", "delete"), ("payments", "delete")]);
    let next = configs([("orders", "compact"), ("shipments", "delete")]);

    let delta = ConfigsDelta::between(Some(&previous), &next).expect("configs moved");
    assert_eq!(
        delta.topics,
        vec![
            Arc::from("orders"),
            Arc::from("payments"),
            Arc::from("shipments"),
        ]
    );
    assert_eq!(ConfigsDelta::between(Some(&next), &next), None);
}

fn log_dirs(dirs: Vec<crate::kafka::storage::LogDir>) -> LogDirTable {
    LogDirTable::assemble(dirs, &mut crate::kafka::store::tables::Interner::default())
}

#[test]
fn log_dir_diff_lists_topics_whose_size_moved() {
    let previous = log_dirs(vec![log_dir(
        1,
        "/data",
        &[("orders", 0, 10), ("payments", 0, 5), ("audit", 0, 1)],
    )]);
    let next = log_dirs(vec![log_dir(
        1,
        "/data",
        &[("orders", 0, 12), ("shipments", 0, 5), ("audit", 0, 1)],
    )]);

    let delta = LogDirsDelta::between(Some(&previous), &next).expect("sizes moved");
    assert_eq!(
        delta.topics,
        [
            Arc::from("orders"),
            Arc::from("payments"),
            Arc::from("shipments")
        ]
    );
    assert!(delta.brokers_changed, "the directory grew");
    assert!(delta.touches_topic("payments"));
    assert!(!delta.touches_topic("audit"));
    assert_eq!(LogDirsDelta::between(Some(&next), &next), None);
}

#[test]
fn a_directory_change_alone_is_a_log_dir_delta() {
    let previous = log_dirs(vec![log_dir(1, "/data", &[("orders", 0, 10)])]);
    let mut failed = log_dir(1, "/data", &[("orders", 0, 10)]);
    failed.error = Some("KafkaStorageError".into());

    let delta = LogDirsDelta::between(Some(&previous), &log_dirs(vec![failed]))
        .expect("the directory went offline");
    assert!(delta.topics.is_empty());
    assert!(delta.brokers_changed);
}

#[test]
fn the_first_log_dir_commit_reports_every_topic() {
    let delta = LogDirsDelta::between(
        None,
        &log_dirs(vec![log_dir(1, "/data", &[("orders", 0, 0)])]),
    )
    .expect("first commit");
    assert_eq!(delta.topics, [Arc::from("orders")]);
    assert!(delta.brokers_changed);
}

#[test]
fn subject_diff_reports_adds_removes_and_version_bumps() {
    let interner = &mut crate::kafka::store::tables::Interner::default();
    let previous = SubjectTable::assemble(
        vec![
            subject("orders-value", 1, 1),
            subject("payments-value", 2, 1),
        ],
        interner,
    );
    let next = SubjectTable::assemble(
        vec![
            subject("orders-value", 1, 2),
            subject("shipments-value", 3, 1),
        ],
        interner,
    );

    let delta = SubjectsDelta::between(Some(&previous), &next).expect("subjects moved");
    assert_eq!(delta.added, [Arc::from("shipments-value")]);
    assert_eq!(delta.removed, [Arc::from("payments-value")]);
    assert_eq!(delta.changed, [Arc::from("orders-value")]);
    assert_eq!(SubjectsDelta::between(Some(&next), &next), None);
}

#[test]
fn a_lone_removal_or_version_bump_is_a_subject_delta() {
    let interner = &mut crate::kafka::store::tables::Interner::default();
    let previous = SubjectTable::assemble(
        vec![
            subject("orders-value", 1, 1),
            subject("payments-value", 2, 1),
        ],
        interner,
    );
    let removed = SubjectTable::assemble(vec![subject("orders-value", 1, 1)], interner);
    let bumped = SubjectTable::assemble(
        vec![
            subject("orders-value", 1, 2),
            subject("payments-value", 2, 1),
        ],
        interner,
    );

    let delta = SubjectsDelta::between(Some(&previous), &removed).expect("a subject went");
    assert_eq!(delta.removed, [Arc::from("payments-value")]);
    let delta = SubjectsDelta::between(Some(&previous), &bumped).expect("a version landed");
    assert_eq!(delta.changed, [Arc::from("orders-value")]);
}
