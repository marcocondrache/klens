use super::*;
use crate::testing::{group, log_dir, metadata, partition, topic};

#[test]
fn the_interner_hands_out_one_allocation_per_name() {
    let mut interner = Interner::default();
    let first = interner.intern("orders");
    let second = interner.intern("orders");
    assert!(Arc::ptr_eq(&first, &second));

    let mut reseeded = Interner::seeded([&first]);
    assert!(Arc::ptr_eq(&reseeded.intern("orders"), &first));
}

#[test]
fn topology_builds_the_reverse_index_at_commit_time() {
    let meta = metadata(vec![
        topic("orders", vec![partition(0, vec![1, 2], vec![1, 2])]),
        topic("payments", vec![partition(0, vec![1], vec![1])]),
    ]);
    let groups = vec![
        group("billing", "orders", vec![0]),
        group("audit", "orders", vec![0]),
    ];

    let topology = Topology::assemble(meta, groups, &mut Interner::default());

    assert_eq!(
        topology.groups_for_topic("orders"),
        ["audit", "billing"].map(Arc::from)
    );
    assert!(topology.groups_for_topic("payments").is_empty());
    assert!(topology.groups_for_topic("ghost").is_empty());
    assert_eq!(topology.topics["orders"].replication_factor(), 2);
    assert_eq!(topology.partition_count(), 2);
}

#[test]
fn topology_interns_topic_names_across_tables() {
    let meta = metadata(vec![topic("orders", vec![partition(0, vec![1], vec![1])])]);
    let topology = Topology::assemble(meta, Vec::new(), &mut Interner::default());

    let key = topology.intern_topic("orders");
    let (stored, _) = topology.topics.get_key_value("orders").unwrap();
    assert!(Arc::ptr_eq(&key, stored));
    assert!(!Arc::ptr_eq(&topology.intern_topic("ghost"), &key));
}

#[test]
fn a_group_that_only_left_offsets_behind_still_indexes_its_topic() {
    let mut snapshot = group("billing", "orders", Vec::new());
    snapshot.members.clear();
    snapshot.committed = vec![CommittedOffset {
        topic: "orders".into(),
        partition: 0,
        offset: 4,
    }];

    let topology = Topology::assemble(
        metadata(vec![topic("orders", vec![partition(0, vec![1], vec![1])])]),
        vec![snapshot],
        &mut Interner::default(),
    );

    assert_eq!(topology.groups_for_topic("orders").len(), 1);
}

#[test]
fn watermark_totals_split_retained_from_produced() {
    let table = WatermarkTable {
        marks: HashMap::from_iter([(
            Arc::from("orders"),
            HashMap::from_iter([
                (0, Watermarks { low: 40, high: 100 }),
                (1, Watermarks { low: 0, high: 10 }),
            ]),
        )]),
    };

    assert_eq!(table.produced("orders"), 110);
    assert_eq!(table.retained("orders"), 70);
    assert_eq!(
        table.get("orders", 1),
        Some(Watermarks { low: 0, high: 10 })
    );
    assert_eq!(table.get("orders", 9), None);
    assert_eq!(table.retained("ghost"), 0);
}

#[test]
fn under_replicated_reads_isr_against_replicas() {
    let healthy = TopicInfo {
        internal: false,
        partitions: vec![partition(0, vec![1, 2], vec![1, 2])],
    };
    let shrunken = TopicInfo {
        internal: false,
        partitions: vec![partition(0, vec![1, 2], vec![1])],
    };
    assert!(!healthy.under_replicated());
    assert!(shrunken.under_replicated());
}

#[test]
fn a_schema_id_is_found_by_subject_and_version() {
    let table = SchemaIdTable {
        subjects: BTreeMap::from([(Arc::from("orders-value"), BTreeMap::from([(1, 5), (2, 6)]))]),
    };

    assert_eq!(table.get("orders-value", 2), Some(6));
    assert_eq!(table.get("orders-value", 3), None);
    assert_eq!(table.get("payments-value", 1), None);
}

#[test]
fn log_dirs_sum_per_directory_and_per_partition() {
    let table = LogDirTable::assemble(
        vec![
            log_dir(1, "/data/b", &[("orders", 0, 300), ("orders", 1, 50)]),
            log_dir(1, "/data/a", &[("payments", 0, 7)]),
            log_dir(2, "/data/a", &[("orders", 0, 280)]),
        ],
        &mut Interner::default(),
    );

    let paths: Vec<&str> = table
        .broker(1)
        .unwrap()
        .iter()
        .map(|dir| dir.path.as_str())
        .collect();
    assert_eq!(paths, ["/data/a", "/data/b"], "directories sort by path");
    assert_eq!(table.broker(1).unwrap()[1].size_bytes, 350);
    assert_eq!(table.broker(1).unwrap()[1].replica_count, 2);
    assert_eq!(table.broker(3), None);

    assert_eq!(
        table.partition("orders", 0),
        Some(PartitionStorage {
            size_bytes: 300,
            disk_bytes: 580,
        }),
        "a trailing follower does not shrink the partition"
    );
    assert_eq!(
        table.topic("orders"),
        Some(PartitionStorage {
            size_bytes: 350,
            disk_bytes: 630,
        })
    );
    assert_eq!(table.partition("orders", 9), None);
    assert_eq!(table.topic("ghost"), None);
}

#[test]
fn a_future_replica_fills_its_directory_but_not_its_partition() {
    let mut moving = log_dir(1, "/data/b", &[("orders", 0, 90)]);
    moving.replicas[0].future = true;

    let table = LogDirTable::assemble(
        vec![log_dir(1, "/data/a", &[("orders", 0, 100)]), moving],
        &mut Interner::default(),
    );

    let target = &table.broker(1).unwrap()[1];
    assert_eq!(target.size_bytes, 90);
    assert_eq!(target.replica_count, 0);
    assert_eq!(
        table.partition("orders", 0),
        Some(PartitionStorage {
            size_bytes: 100,
            disk_bytes: 100,
        })
    );
}

#[test]
fn log_dirs_intern_topic_names_they_already_know() {
    let mut interner = Interner::default();
    let known = interner.intern("orders");

    let table = LogDirTable::assemble(
        vec![log_dir(1, "/data", &[("orders", 0, 1)])],
        &mut interner,
    );

    let (stored, _) = table.partitions.get_key_value("orders").unwrap();
    assert!(Arc::ptr_eq(stored, &known));
}
