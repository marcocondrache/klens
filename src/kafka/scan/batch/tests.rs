use super::*;

fn key(timestamp: i64, partition: i32, offset: i64) -> SortKey {
    SortKey {
        timestamp,
        partition,
        offset,
    }
}

#[test]
fn retains_best_records_in_both_orders() {
    for (order, expected) in [
        (RecordOrder::Newest, vec![50, 40, 30]),
        (RecordOrder::Oldest, vec![10, 20, 30]),
    ] {
        let mut batch = RecordBatch::new(3, order, CursorDirection::Forward);
        for timestamp in [30, 10, 50, 20, 40] {
            batch.push(key(timestamp, 0, timestamp), timestamp);
        }
        assert_eq!(batch.into_sorted(), expected);
    }
}

#[test]
fn timestamp_ties_use_partition_then_offset() {
    for (order, expected) in [
        (RecordOrder::Newest, vec![(0, 3), (0, 1), (1, 4)]),
        (RecordOrder::Oldest, vec![(0, 1), (0, 3), (1, 2)]),
    ] {
        let mut batch = RecordBatch::new(3, order, CursorDirection::Forward);
        for (partition, offset) in [(1, 2), (0, 1), (1, 4), (0, 3), (2, 0)] {
            batch.push(key(100, partition, offset), (partition, offset));
        }
        assert_eq!(batch.into_sorted(), expected);
    }
}

#[test]
fn a_backward_batch_keeps_the_ties_its_order_puts_last() {
    for (order, expected) in [
        (RecordOrder::Newest, vec![(2, 0), (1, 2), (1, 4)]),
        (RecordOrder::Oldest, vec![(2, 0), (1, 4), (1, 2)]),
    ] {
        let mut batch = RecordBatch::new(3, order, CursorDirection::Backward);
        for (partition, offset) in [(1, 2), (0, 1), (1, 4), (0, 3), (2, 0)] {
            batch.push(key(100, partition, offset), (partition, offset));
        }
        assert_eq!(batch.into_sorted(), expected);
    }
}

#[test]
fn exact_ties_preserve_input_order() {
    for order in [RecordOrder::Newest, RecordOrder::Oldest] {
        let mut batch = RecordBatch::new(3, order, CursorDirection::Forward);
        for value in ["first", "second", "third", "fourth"] {
            batch.push(key(100, 0, 1), value);
        }
        let better = if order == RecordOrder::Newest { 200 } else { 0 };
        batch.push(key(better, 0, 2), "better");
        assert_eq!(batch.into_sorted(), vec!["better", "first", "second"]);
    }
}

#[test]
fn empty_and_zero_capacity_batches_are_empty() {
    for order in [RecordOrder::Newest, RecordOrder::Oldest] {
        assert!(
            RecordBatch::<i64>::new(10, order, CursorDirection::Forward)
                .into_sorted()
                .is_empty()
        );
        let mut batch = RecordBatch::new(0, order, CursorDirection::Forward);
        for offset in 0..100 {
            batch.push(key(offset, 0, offset), offset);
            assert!(batch.entries.is_empty());
        }
        assert!(!batch.admits(&key(0, 0, 0)));
        assert!(batch.into_sorted().is_empty());
    }
}

#[test]
fn a_full_batch_counts_what_it_let_go() {
    let mut batch = RecordBatch::new(2, RecordOrder::Newest, CursorDirection::Forward);
    assert!(batch.is_empty());

    batch.push(key(10, 0, 1), "a");
    assert!(!batch.is_empty());
    assert_eq!(batch.displaced(), 0);

    batch.push(key(20, 0, 2), "b");
    batch.push(key(30, 0, 3), "c");
    batch.push(key(5, 0, 4), "d");

    assert_eq!(batch.displaced(), 2, "one evicted, one never kept");
    assert_eq!(batch.into_sorted(), vec!["c", "b"]);
}

#[test]
fn an_underfilled_batch_admits_everything() {
    let mut batch = RecordBatch::new(2, RecordOrder::Newest, CursorDirection::Forward);
    assert!(batch.admits(&key(0, 0, 0)));
    batch.push(key(100, 0, 1), "a");
    assert!(batch.admits(&key(0, 0, 0)));
    assert!(!batch.is_full());
}

#[test]
fn a_full_batch_only_admits_records_better_than_its_worst() {
    let mut batch = RecordBatch::new(2, RecordOrder::Newest, CursorDirection::Forward);
    batch.push(key(100, 0, 1), "a");
    batch.push(key(90, 0, 2), "b");

    assert!(batch.is_full());
    assert!(batch.admits(&key(95, 0, 3)), "newer than the worst kept");
    assert!(!batch.admits(&key(80, 0, 4)), "older than the worst kept");
    assert!(
        !batch.admits(&key(90, 0, 2)),
        "a tie loses to the record already held"
    );
}

#[test]
fn admits_follows_the_batch_order() {
    let mut batch = RecordBatch::new(1, RecordOrder::Oldest, CursorDirection::Forward);
    batch.push(key(100, 0, 1), "a");

    assert!(batch.admits(&key(50, 0, 2)));
    assert!(!batch.admits(&key(150, 0, 2)));
}

#[test]
fn large_input_matches_stable_sort_and_stays_bounded() {
    let records: Vec<(SortKey, usize)> = (0..10_000)
        .map(|index| {
            (
                key((index * 7919) % 101, (index % 7) as i32, index % 13),
                index as usize,
            )
        })
        .collect();

    for order in [RecordOrder::Newest, RecordOrder::Oldest] {
        let mut sorted = records.clone();
        sorted.sort_by(|left, right| left.0.cmp_for_order(&right.0, order));
        let expected: Vec<usize> = sorted.iter().map(|(_, index)| *index).collect();

        for limit in [0, 1, 7, 128, records.len(), records.len() + 1] {
            let mut batch = RecordBatch::new(limit, order, CursorDirection::Forward);
            for (index, (key, value)) in records.iter().enumerate() {
                batch.push(*key, *value);
                assert_eq!(batch.entries.len(), limit.min(index + 1));
            }
            assert_eq!(batch.into_sorted(), expected[..limit.min(expected.len())]);
        }
    }
}
