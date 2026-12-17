use krafka::admin::{ListOffsetsOptions, OffsetSpec};
use krafka::testing::ApiKey;
use krafka::testing::Control;

use super::*;
use crate::kafka::client::testing::Broker;
use crate::testing::eventually;

fn window(partition: i32, start: i64, end: i64) -> PartitionWindow {
    PartitionWindow {
        partition,
        start,
        end,
    }
}

async fn read(scan: &ScanLease, window: PartitionWindow) -> Vec<i64> {
    let mut offsets = Vec::new();
    while (offsets.len() as i64) < window.end - window.start {
        let polled = scan.poll(Duration::from_secs(1)).await.expect("poll");
        if polled.is_empty() {
            break;
        }
        offsets.extend(
            polled
                .into_iter()
                .map(|record| record.offset)
                .filter(|offset| (window.start..window.end).contains(offset)),
        );
    }
    offsets
}

#[test]
fn a_reader_asks_for_at_most_half_a_response_frame() {
    let config = ReaderConfig::new(&Tuning::default(), Duration::from_millis(250));

    assert_eq!(
        config.fetch_max_bytes,
        16 * 1024 * 1024,
        "a fetch wider than the frame limit would be unreadable"
    );
    assert_eq!(config.fetch_wait, Duration::from_millis(250));
}

#[test]
fn a_reader_never_asks_the_broker_for_a_zero_wait() {
    let config = ReaderConfig::new(&Tuning::default(), Duration::ZERO);

    assert_eq!(
        config.fetch_wait, MIN_FETCH_WAIT,
        "Redpanda never answers a fetch-session close with max_wait_ms 0"
    );
}

#[tokio::test]
async fn a_released_consumer_serves_the_next_page_of_the_same_topic() {
    let broker = Broker::orders(4).await;
    let client = broker.client().await;
    let link = client.link().await.unwrap();

    let first = link
        .scans
        .acquire("orders", &[window(0, 0, 2)])
        .await
        .unwrap();
    assert_eq!(read(&first, window(0, 0, 2)).await, vec![0, 1]);
    first.close().await;
    assert_eq!(link.scans.parked("orders"), 1);
    let lookups = broker.request_count(ApiKey::ListOffsets);

    let second = link
        .scans
        .acquire("orders", &[window(0, 2, 4)])
        .await
        .unwrap();

    assert_eq!(
        link.scans.parked("orders"),
        0,
        "the next page of a topic takes the consumer it left behind"
    );
    assert_eq!(read(&second, window(0, 2, 4)).await, vec![2, 3]);
    second.close().await;
    assert_eq!(
        broker.request_count(ApiKey::ListOffsets),
        lookups,
        "the pooled consumer already knows where it is"
    );
}

#[tokio::test]
async fn a_waiting_fetch_does_not_hold_up_admin_calls() {
    let broker = Broker::orders(2).await;
    let client = broker.client().await;
    let link = client.link().await.unwrap();
    let scan = link
        .scans
        .acquire("orders", &[window(0, 0, 2)])
        .await
        .unwrap();
    broker.on(ApiKey::Fetch, |_| Control::Delay(Duration::from_secs(3)));
    broker.clear_requests();

    let polling = tokio::spawn(async move { scan.poll(Duration::from_secs(5)).await });
    assert!(
        broker
            .wait_for_requests(ApiKey::Fetch, 1, Duration::from_secs(2))
            .await
    );
    let listed = tokio::time::timeout(
        Duration::from_secs(1),
        link.transport.admin.list_offsets(
            [(TopicPartition::new("orders", 0), OffsetSpec::Latest)],
            ListOffsetsOptions::default(),
        ),
    )
    .await;

    assert!(
        listed.is_ok_and(|listed| listed.is_ok()),
        "an admin call must not queue behind a scan's fetch"
    );
    polling.abort();
}

#[tokio::test]
async fn a_window_after_the_log_end_does_not_wait_for_new_records() {
    let broker = Broker::orders(4).await;
    let mut tuning = Tuning::default();
    tuning.scan.poll_wait = Duration::from_secs(30);
    let client = broker.client_with(&tuning).await;
    let link = client.link().await.unwrap();
    let scan = link
        .scans
        .acquire("orders", &[window(0, 2, 4)])
        .await
        .unwrap();
    assert_eq!(read(&scan, window(0, 2, 4)).await, vec![2, 3]);

    scan.reassign(&[window(0, 0, 2)]).await.unwrap();

    assert_eq!(
        read(&scan, window(0, 0, 2)).await,
        vec![0, 1],
        "an older window must not queue behind the fetch waiting at the log end"
    );
}

#[tokio::test]
async fn a_consumer_that_failed_mid_page_is_closed_instead_of_pooled() {
    let broker = Broker::orders(2).await;
    let client = broker.client().await;
    let link = client.link().await.unwrap();
    let scan = link
        .scans
        .acquire("orders", &[window(0, 0, 2)])
        .await
        .unwrap();
    let consumer = Arc::clone(&scan.consumer);
    // krafka retries a failed fetch inside poll and accepts any partition
    // on assign, so no broker answer fails the lease on cue.
    scan.reusable.store(false, Ordering::SeqCst);
    scan.close().await;

    assert_eq!(
        link.scans.parked("orders"),
        0,
        "a consumer that failed mid-page must not be handed out again"
    );
    eventually("a consumer the pool does not keep closing", || {
        consumer.is_closed()
    })
    .await;
}

#[tokio::test]
async fn a_window_read_to_its_end_reports_its_position_and_no_lag() {
    let broker = Broker::orders(2).await;
    let client = broker.client().await;
    let link = client.link().await.unwrap();

    let scan = link
        .scans
        .acquire("orders", &[window(0, 0, 2)])
        .await
        .unwrap();

    assert_eq!(scan.position(0).await, Some(0));
    assert_eq!(
        scan.lags().await.get(&0),
        None,
        "nothing fetched yet, so the high watermark is unknown"
    );
    assert_eq!(read(&scan, window(0, 0, 2)).await, vec![0, 1]);
    assert_eq!(scan.position(0).await, Some(2));
    assert_eq!(scan.lags().await.get(&0), Some(&0));

    scan.close().await;
}

#[tokio::test]
async fn reseeking_between_passes_does_not_look_offsets_up_again() {
    let broker = Broker::orders(4).await;
    let client = broker.client().await;
    let link = client.link().await.unwrap();

    let scan = link
        .scans
        .acquire("orders", &[window(0, 2, 4)])
        .await
        .unwrap();
    assert_eq!(read(&scan, window(0, 2, 4)).await, vec![2, 3]);
    let after_first = broker.request_count(ApiKey::ListOffsets);

    scan.reassign(&[window(0, 0, 2)]).await.unwrap();

    assert_eq!(read(&scan, window(0, 0, 2)).await, vec![0, 1]);
    assert_eq!(
        broker.request_count(ApiKey::ListOffsets),
        after_first,
        "a second pass reuses the consumer's known position"
    );
    scan.close().await;
}
