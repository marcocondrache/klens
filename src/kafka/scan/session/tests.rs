use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use super::*;
use crate::kafka::metadata::Watermarks;
use crate::kafka::scan::cursor::Remaining;
use crate::kafka::scan::filter::CompiledFilter;
use crate::kafka::scan::query::TimestampRange;
use crate::kafka::session::watermarks;
use crate::testing::{Api, FakeCluster, FixtureRecord, card_record, framed};

const LIMITS: RecordLimits = RecordLimits {
    max_limit: NonZeroUsize::new(500).unwrap(),
    min_window: 1,
    window_multiplier: 2,
    search_window_multiplier: 2,
};

fn stored(partition: i32, offset: i64, key: impl Into<Bytes>) -> FixtureRecord {
    FixtureRecord::order(partition, offset).key(key)
}

fn delayed(offsets: &[i64], delay: Duration) -> FakeCluster {
    FakeCluster::local()
        .with_records(
            offsets
                .iter()
                .map(|&offset| stored(0, offset, "hit"))
                .collect(),
        )
        .with_records_delay(delay)
        .with_consume_timeout(Duration::from_secs(10))
}

fn query() -> RecordQuery {
    RecordQuery {
        topic: "orders.created".into(),
        partitions: vec![0],
        filter: CompiledFilter::contains("hit").unwrap(),
        timestamps: TimestampRange::UNBOUNDED,
        limit: 2,
        order: RecordOrder::Oldest,
        cursor: None,
        schema_id: None,
    }
}

fn marks(low: i64, high: i64) -> HashMap<i32, Watermarks> {
    HashMap::from_iter([(0, Watermarks { low, high })])
}

async fn fetch_page(
    session: &FakeCluster,
    query: &RecordQuery,
    partitions: &[i32],
    watermarks: &HashMap<i32, Watermarks>,
) -> Result<RecordPage, KafkaError> {
    let span = LogSpan::new(partitions.to_vec(), watermarks.clone());
    PageRequest::new(query.clone(), LIMITS)?
        .fetch(session, &span)
        .await
}

fn offsets(page: &RecordPage) -> Vec<i64> {
    page.records.iter().map(|record| record.offset).collect()
}

#[test]
fn a_scan_tracks_half_open_windows_across_interleaved_partitions() {
    let mut scan = WindowScan::new(&[
        PartitionWindow {
            partition: 0,
            start: 10,
            end: 12,
        },
        PartitionWindow {
            partition: 1,
            start: 20,
            end: 23,
        },
    ]);

    assert!(!scan.accept(0, 9));
    assert!(scan.accept(0, 10));
    assert!(scan.accept(1, 20));
    assert!(scan.accept(0, 11));
    assert!(!scan.remaining.contains_key(&0));
    assert!(!scan.accept(0, 12));
    assert!(scan.accept(1, 22));
    assert!(scan.remaining.is_empty());
    assert_eq!(scan.completed.len(), 2);
}

#[test]
fn a_compacted_gap_completes_a_window_without_accepting_an_outside_record() {
    let window = PartitionWindow {
        partition: 0,
        start: 10,
        end: 20,
    };
    let mut scan = WindowScan::new(&[window]);

    assert!(!scan.accept(1, 10));
    assert!(scan.accept(0, 12));
    assert!(!scan.accept(0, 25));
    assert!(scan.remaining.is_empty());
    assert!(scan.outcome(&[window], RecordOrder::Oldest).complete);
}

#[test]
fn only_completed_windows_are_finished() {
    let first = PartitionWindow {
        partition: 0,
        start: 0,
        end: 2,
    };
    let second = PartitionWindow {
        partition: 1,
        start: 0,
        end: 2,
    };
    let mut scan = WindowScan::new(&[first, second]);

    scan.accept(0, 1);

    assert_eq!(scan.finished(&[first, second]), vec![first]);
}

#[test]
fn an_abandoned_window_does_not_advance_its_cursor() {
    let window = PartitionWindow {
        partition: 0,
        start: 10,
        end: 20,
    };
    let scan = WindowScan::new(&[window]);

    let newest = scan.outcome(&[window], RecordOrder::Newest);
    assert!(!newest.complete);
    assert!(!newest.scanned);
    assert_eq!(newest.covered[0].start, 20);
    assert_eq!(newest.covered[0].end, 20);

    let oldest = scan.outcome(&[window], RecordOrder::Oldest);
    assert_eq!(oldest.covered[0].start, 10);
    assert_eq!(oldest.covered[0].end, 10);
}

#[tokio::test(start_paused = true)]
async fn one_consumer_serves_every_full_width_pass_as_the_limit_shrinks() {
    let session = delayed(&[0, 6, 12, 13], Duration::from_secs(1));
    let mut query = query();
    query.limit = 3;
    let started = Instant::now();

    let page = fetch_page(&session, &query, &[0], &marks(0, 24))
        .await
        .unwrap();

    assert_eq!(started.elapsed(), Duration::from_secs(3));
    assert_eq!(offsets(&page), vec![0, 6, 12]);
    assert_eq!(session.calls(Api::OpenScan), 1);
    assert_eq!(
        session.assigned_windows(),
        vec![vec![(0, 0, 6)], vec![(0, 6, 12)], vec![(0, 12, 18)]],
        "a shrinking remaining limit never narrows a window"
    );
    assert!(page.complete);
    assert!(page.has_more());
    assert_eq!(
        RecordCursor::parse(page.next_cursor.as_deref().unwrap())
            .unwrap()
            .remaining,
        Remaining::From(BTreeMap::from([(0, 13)]))
    );
}

#[tokio::test(start_paused = true)]
async fn empty_scan_results_advance_until_exhaustion() {
    let session = delayed(&[], Duration::from_secs(1));

    let page = fetch_page(&session, &query(), &[0], &marks(0, 8))
        .await
        .unwrap();

    assert!(page.records.is_empty());
    assert!(page.complete);
    assert!(!page.has_more());
    assert_eq!(
        session.assigned_windows(),
        vec![vec![(0, 0, 4)], vec![(0, 4, 8)]]
    );
}

#[tokio::test(start_paused = true)]
async fn a_schema_override_alone_reads_one_browse_pass() {
    let session = delayed(&[], Duration::from_secs(1));
    let mut query = query();
    query.filter = None;
    query.schema_id = Some(7);

    let page = fetch_page(&session, &query, &[0], &marks(0, 8))
        .await
        .unwrap();

    assert!(page.records.is_empty());
    assert!(page.has_more());
    assert_eq!(session.assigned_windows(), vec![vec![(0, 0, 4)]]);
}

#[tokio::test(start_paused = true)]
async fn an_exhausted_cursor_never_opens_a_consumer() {
    let session = delayed(&[], Duration::from_secs(11));
    let mut query = query();
    query.cursor = Some(RecordCursor {
        order: RecordOrder::Oldest,
        remaining: Remaining::From(BTreeMap::from([(0, 8)])),
    });
    let started = Instant::now();

    let page = fetch_page(&session, &query, &[0], &marks(0, 8))
        .await
        .unwrap();

    assert!(page.records.is_empty());
    assert!(!page.has_more());
    assert_eq!(session.calls(Api::OpenScan), 0);
    assert_eq!(started.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn the_deadline_returns_what_the_scan_already_found() {
    let session = delayed(&[0, 4], Duration::from_secs(6));
    let started = Instant::now();

    let page = fetch_page(&session, &query(), &[0], &marks(0, 12))
        .await
        .unwrap();

    assert_eq!(started.elapsed(), Duration::from_secs(10));
    assert_eq!(offsets(&page), vec![0]);
    assert!(!page.complete, "the second pass never finished its window");
    assert!(page.has_more());
    assert_eq!(
        RecordCursor::parse(page.next_cursor.as_deref().unwrap())
            .unwrap()
            .remaining,
        Remaining::From(BTreeMap::from([(0, 4)])),
        "the abandoned window is re-read, not skipped"
    );
}

#[tokio::test(start_paused = true)]
async fn a_deadline_before_any_window_completes_is_a_timeout() {
    let session = delayed(&[0], Duration::from_secs(11));
    let mut query = query();
    query.filter = None;

    let error = fetch_page(&session, &query, &[0], &marks(0, 12))
        .await
        .unwrap_err();

    assert!(matches!(error, KafkaError::Timeout));
    assert_eq!(error.code(), "TIMEOUT");
    assert_eq!(session.calls(Api::OpenScan), 1);
}

#[tokio::test(start_paused = true)]
async fn the_filter_pass_cap_returns_a_resumable_cursor() {
    let session = delayed(&[256], Duration::from_millis(1));
    let mut query = query();

    let page = fetch_page(&session, &query, &[0], &marks(0, 260))
        .await
        .unwrap();

    assert!(page.records.is_empty());
    assert!(page.has_more());
    assert_eq!(session.assigned_windows().len(), MAX_FILTER_PASSES);
    let cursor = RecordCursor::parse(page.next_cursor.as_deref().unwrap()).unwrap();
    assert_eq!(
        cursor.remaining,
        Remaining::From(BTreeMap::from([(0, 256)]))
    );

    query.cursor = Some(cursor);
    let next = fetch_page(&session, &query, &[0], &marks(0, 260))
        .await
        .unwrap();

    assert_eq!(offsets(&next), vec![256]);
    assert!(!next.has_more());
}

#[tokio::test(start_paused = true)]
async fn a_page_reached_by_cursor_carries_an_edge_back() {
    let session = delayed(&[0, 1, 2, 3], Duration::from_millis(1));
    let mut query = query();
    query.filter = None;
    query.cursor = Some(RecordCursor {
        order: RecordOrder::Oldest,
        remaining: Remaining::From(BTreeMap::from([(0, 2)])),
    });

    let page = fetch_page(&session, &query, &[0], &marks(0, 8))
        .await
        .unwrap();

    assert_eq!(offsets(&page), vec![2, 3]);
    let previous = RecordCursor::parse(page.prev_cursor.as_deref().unwrap()).unwrap();
    assert_eq!(previous.direction(), CursorDirection::Backward);
    assert_eq!(
        previous.remaining,
        Remaining::Before(BTreeMap::from([(0, 2)]))
    );
}

#[tokio::test(start_paused = true)]
async fn the_first_page_has_no_previous_edge() {
    let session = delayed(&[0, 1, 2, 3], Duration::from_millis(1));
    let mut query = query();
    query.filter = None;

    let page = fetch_page(&session, &query, &[0], &marks(0, 8))
        .await
        .unwrap();

    assert!(page.prev_cursor.is_none());
    assert!(page.has_more());
}

#[tokio::test(start_paused = true)]
async fn a_backward_page_walks_the_other_way_and_returns_query_order() {
    let session = delayed(&[0, 1, 2, 3, 4, 5], Duration::from_millis(1));
    let mut query = query();
    query.filter = None;
    query.order = RecordOrder::Newest;
    query.cursor = Some(RecordCursor {
        order: RecordOrder::Newest,
        remaining: Remaining::From(BTreeMap::from([(0, 2)])),
    });

    let page = fetch_page(&session, &query, &[0], &marks(0, 6))
        .await
        .unwrap();

    assert_eq!(
        session.assigned_windows(),
        vec![vec![(0, 2, 6)]],
        "a backward newest page reads forward from its near edge"
    );
    assert_eq!(offsets(&page), vec![3, 2], "still newest-first");
    let next = RecordCursor::parse(page.next_cursor.as_deref().unwrap()).unwrap();
    assert_eq!(next.direction(), CursorDirection::Forward);
    assert_eq!(next.remaining, Remaining::Before(BTreeMap::from([(0, 2)])));
}

type Page = (Vec<(i32, i64)>, Option<String>, Option<String>);

fn two_partitions() -> FakeCluster {
    let records = (0..5)
        .map(|offset| stored(0, offset, "p0"))
        .chain((0..2).map(|offset| stored(1, offset, "p1")))
        .collect();
    FakeCluster::local()
        .with_records(records)
        .with_consume_timeout(Duration::from_secs(10))
}

fn produce_late_to_partition_1(session: &FakeCluster) {
    for offset in 2..4 {
        session.produce(stored(1, offset, "late").at(10 + offset));
    }
}

async fn fetch(session: &FakeCluster, order: RecordOrder, token: Option<&str>) -> Page {
    let mut query = query();
    query.filter = None;
    query.order = order;
    query.partitions = vec![0, 1];
    query.cursor = token.map(|token| RecordCursor::parse(token).unwrap());
    let watermarks = watermarks(
        session,
        &HashMap::from_iter([(query.topic.clone(), vec![0, 1])]),
    )
    .await
    .unwrap()
    .remove(&query.topic)
    .unwrap();

    let page = fetch_page(session, &query, &[0, 1], &watermarks)
        .await
        .unwrap();
    let records = page
        .records
        .iter()
        .map(|record| (record.partition, record.offset))
        .collect();
    (records, page.next_cursor, page.prev_cursor)
}

async fn page_through(order: RecordOrder) -> (Vec<Page>, Vec<Page>) {
    let session = two_partitions();

    let mut forward = vec![fetch(&session, order, None).await];
    while let Some(next) = forward.last().unwrap().1.clone() {
        forward.push(fetch(&session, order, Some(&next)).await);
    }
    let mut backward = Vec::new();
    let mut prev = forward.last().unwrap().2.clone();
    while let Some(token) = prev {
        let page = fetch(&session, order, Some(&token)).await;
        prev = page.2.clone();
        backward.push(page);
    }
    (forward, backward)
}

fn page(records: &[(i32, i64)], next: Option<&str>, prev: Option<&str>) -> Page {
    (
        records.to_vec(),
        next.map(str::to_owned),
        prev.map(str::to_owned),
    )
}

fn retraced(forward: &[Page]) -> Vec<Page> {
    forward[..forward.len() - 1].iter().rev().cloned().collect()
}

#[tokio::test(start_paused = true)]
async fn oldest_pages_forward_to_the_end_and_back_over_every_record() {
    let (forward, backward) = page_through(RecordOrder::Oldest).await;

    assert_eq!(
        forward,
        vec![
            page(&[(0, 0), (1, 0)], Some("v2:o:f:0:1,1:1"), None),
            page(
                &[(0, 1), (1, 1)],
                Some("v2:o:f:0:2,1:2"),
                Some("v2:o:b:0:1,1:1")
            ),
            page(
                &[(0, 2), (0, 3)],
                Some("v2:o:f:0:4,1:2"),
                Some("v2:o:b:0:2,1:2")
            ),
            page(&[(0, 4)], None, Some("v2:o:b:0:4,1:2")),
        ]
    );
    assert_eq!(backward, retraced(&forward));
}

#[tokio::test(start_paused = true)]
async fn newest_pages_forward_to_the_end_and_back_over_every_record() {
    let (forward, backward) = page_through(RecordOrder::Newest).await;

    assert_eq!(
        forward,
        vec![
            page(&[(0, 4), (0, 3)], Some("v2:n:f:0:3,1:2"), None),
            page(
                &[(0, 2), (0, 1)],
                Some("v2:n:f:0:1,1:2"),
                Some("v2:n:b:0:3,1:2")
            ),
            page(
                &[(1, 1), (0, 0)],
                Some("v2:n:f:0:0,1:1"),
                Some("v2:n:b:0:1,1:2")
            ),
            page(&[(1, 0)], None, Some("v2:n:b:0:0,1:1")),
        ]
    );
    assert_eq!(backward, retraced(&forward));
}

#[tokio::test(start_paused = true)]
async fn an_oldest_page_back_leaves_out_records_produced_after_a_partition_ran_out() {
    let session = two_partitions();
    let first = fetch(&session, RecordOrder::Oldest, None).await;
    let second = fetch(&session, RecordOrder::Oldest, first.1.as_deref()).await;

    produce_late_to_partition_1(&session);
    let third = fetch(&session, RecordOrder::Oldest, second.1.as_deref()).await;
    let back = fetch(&session, RecordOrder::Oldest, third.2.as_deref()).await;

    assert_eq!(back, second);
}

#[tokio::test(start_paused = true)]
async fn a_newest_page_forward_again_leaves_out_records_produced_after_a_partition_ran_out() {
    let session = two_partitions();
    let first = fetch(&session, RecordOrder::Newest, None).await;
    let second = fetch(&session, RecordOrder::Newest, first.1.as_deref()).await;
    let third = fetch(&session, RecordOrder::Newest, second.1.as_deref()).await;

    produce_late_to_partition_1(&session);
    let back = fetch(&session, RecordOrder::Newest, third.2.as_deref()).await;
    let again = fetch(&session, RecordOrder::Newest, back.1.as_deref()).await;

    assert_eq!(back, second);
    assert_eq!(again, third);
}

#[tokio::test(start_paused = true)]
async fn oldest_pages_reach_records_produced_after_a_partition_ran_out() {
    let session = two_partitions();
    let first = fetch(&session, RecordOrder::Oldest, None).await;
    let second = fetch(&session, RecordOrder::Oldest, first.1.as_deref()).await;

    produce_late_to_partition_1(&session);
    let third = fetch(&session, RecordOrder::Oldest, second.1.as_deref()).await;
    let fourth = fetch(&session, RecordOrder::Oldest, third.1.as_deref()).await;
    let fifth = fetch(&session, RecordOrder::Oldest, fourth.1.as_deref()).await;

    assert_eq!(third.0, vec![(0, 2), (0, 3)]);
    assert_eq!(fourth.0, vec![(0, 4), (1, 2)]);
    assert_eq!(fifth, page(&[(1, 3)], None, Some("v2:o:b:0:5,1:3")));
}

#[tokio::test(start_paused = true)]
async fn a_filter_skips_decoding_records_that_cannot_reach_the_page() {
    let records: Vec<FixtureRecord> = (0..8).map(|offset| stored(0, offset, "hit")).collect();
    let session = FakeCluster::local()
        .with_records(records)
        .with_consume_timeout(Duration::from_secs(10));
    let mut query = query();
    query.limit = 2;

    let page = fetch_page(&session, &query, &[0], &marks(0, 8))
        .await
        .unwrap();

    assert_eq!(offsets(&page), vec![0, 1]);
    assert_eq!(
        session.decoded_payloads(),
        2,
        "the heap fills after two records and rejects the rest before decoding"
    );
}

#[tokio::test(start_paused = true)]
async fn a_schema_id_past_the_ascii_range_survives_the_wire_frame() {
    let record = FixtureRecord::order(0, 0)
        .key("ord_0")
        .value(framed(300, r#"{"orderId":"ord_0"}"#));
    let session = FakeCluster::local()
        .with_records(vec![record])
        .with_consume_timeout(Duration::from_secs(10));
    let mut query = query();
    query.filter = None;

    let page = fetch_page(&session, &query, &[0], &marks(0, 1))
        .await
        .unwrap();

    assert_eq!(page.records.len(), 1);
    assert_eq!(page.records[0].schema_id, Some(300));
    assert_eq!(
        page.records[0].value.as_deref(),
        Some(r#"{"orderId":"ord_0"}"#)
    );
}

const PAN: &str = "4111111111111111";

const RULES: &str = "
        secret: {value: 0123456789abcdef0123456789abcdef}
        rules:
          - topics: ['orders.*']
            headers: ['x-user-id']
            fields:
              - path: card.number
                strategy: hash
    ";

fn cards() -> FakeCluster {
    let records = (0..4).map(|offset| card_record(offset, PAN)).collect();

    FakeCluster::local()
        .with_records(records)
        .with_obfuscation(RULES)
        .with_consume_timeout(Duration::from_secs(10))
}

async fn card_page(session: &FakeCluster, filter: Option<CompiledFilter>) -> RecordPage {
    let mut query = query();
    query.filter = filter;
    query.limit = 4;

    fetch_page(session, &query, &[0], &marks(0, 4))
        .await
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn a_filter_matches_the_token_the_page_shows() {
    let page = card_page(&cards(), CompiledFilter::contains("kx:").unwrap()).await;

    assert_eq!(offsets(&page), vec![0, 1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn a_value_the_codec_declined_is_masked_rather_than_served_raw() {
    let unframed = card_record(0, PAN).value(format!(r#"{{"card":{{"number":"{PAN}"}}}}"#));

    let session = FakeCluster::local()
        .with_records(vec![unframed])
        .with_obfuscation(RULES)
        .with_consume_timeout(Duration::from_secs(10));

    let page = card_page(&session, None).await;

    assert_eq!(
        page.records[0].value.as_deref(),
        Some("***"),
        "an unframed value cannot be walked, so the whole value fails closed"
    );
}

const PATTERNS: &str = r"
        secret: {value: 0123456789abcdef0123456789abcdef}
        rules:
          - topics: ['orders.*']
            patterns:
              - regex: '\d{13,19}'
                strategy: hash
    ";

fn text_orders() -> FakeCluster {
    let records = (0..4)
        .map(|offset| card_record(offset, PAN).value(format!("charged {PAN} on order {offset}")))
        .collect();

    FakeCluster::local()
        .with_records(records)
        .with_obfuscation(PATTERNS)
        .with_consume_timeout(Duration::from_secs(10))
}

#[tokio::test(start_paused = true)]
async fn a_contains_filter_cannot_be_an_oracle_for_a_pattern_rule_either() {
    let session = text_orders();

    assert!(
        card_page(&session, CompiledFilter::contains("4111").unwrap())
            .await
            .records
            .is_empty(),
        "raw bytes must stay out of reach of a filter on a rewritten topic"
    );
    assert_eq!(
        card_page(&session, CompiledFilter::contains("on order 2").unwrap())
            .await
            .records
            .len(),
        1,
        "text no pattern matches still filters"
    );
}

#[tokio::test(start_paused = true)]
async fn an_empty_page_still_says_its_topic_is_obfuscated() {
    let session = cards();
    let query = query();

    let page = fetch_page(&session, &query, &[0], &marks(0, 0))
        .await
        .unwrap();

    assert!(page.records.is_empty());
    assert!(
        page.obfuscated,
        "a page with nothing on it still describes its topic"
    );
}
