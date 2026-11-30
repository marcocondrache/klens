use krafka::error::{ErrorCode, KrafkaError};
use krafka::testing::{ApiKey, Control};

use super::*;
use crate::kafka::client::testing::Broker;

const MARKS: Watermarks = Watermarks { low: 10, high: 50 };

fn assert_denied(planned: &Result<Vec<OffsetMove>, KafkaError>) {
    assert!(
        matches!(
            planned,
            Err(KafkaError::Krafka(KrafkaError::Broker {
                code: ErrorCode::TopicAuthorizationFailed,
                ..
            }))
        ),
        "{planned:?}"
    );
}

#[tokio::test]
async fn a_reset_fails_when_kafka_fails_to_list_either_end_of_the_log() {
    let broker = Broker::orders(4).await;
    let client = broker.client().await;
    broker.on_once(ApiKey::ListOffsets, |_| {
        Control::Error(ErrorCode::TopicAuthorizationFailed)
    });

    let planned = plan_reset(
        &client,
        "billing",
        Some(("orders", &[0])),
        ResetTarget::Earliest,
    )
    .await;

    assert_denied(&planned);
}

#[tokio::test]
async fn a_reset_by_time_fails_when_kafka_fails_the_time_lookup() {
    let broker = Broker::orders(4).await;
    let client = broker.client().await;
    broker.clear_requests();
    // The two watermark lookups come first.
    broker.on(ApiKey::ListOffsets, |request| {
        if request.api_call_index < 2 {
            Control::Pass
        } else {
            Control::Error(ErrorCode::TopicAuthorizationFailed)
        }
    });

    let planned = plan_reset(
        &client,
        "billing",
        Some(("orders", &[0])),
        ResetTarget::Timestamp(0),
    )
    .await;

    assert_denied(&planned);
}

#[test]
fn the_log_ends_place_at_the_watermarks() {
    assert_eq!(ResetTarget::Earliest.place(Some(30), MARKS, None), Some(10));
    assert_eq!(ResetTarget::Latest.place(Some(30), MARKS, None), Some(50));
}

#[test]
fn an_offset_outside_the_log_clamps_to_its_nearest_end() {
    assert_eq!(ResetTarget::Offset(25).place(None, MARKS, None), Some(25));
    assert_eq!(ResetTarget::Offset(3).place(None, MARKS, None), Some(10));
    assert_eq!(ResetTarget::Offset(90).place(None, MARKS, None), Some(50));
}

#[test]
fn a_shift_moves_from_the_committed_offset_and_clamps() {
    assert_eq!(
        ResetTarget::Shift(-5).place(Some(30), MARKS, None),
        Some(25)
    );
    assert_eq!(
        ResetTarget::Shift(-40).place(Some(30), MARKS, None),
        Some(10)
    );
    assert_eq!(
        ResetTarget::Shift(40).place(Some(30), MARKS, None),
        Some(50)
    );
    assert_eq!(
        ResetTarget::Shift(i64::MAX).place(Some(30), MARKS, None),
        Some(50)
    );
    assert_eq!(ResetTarget::Shift(-5).place(None, MARKS, None), None);
}

#[test]
fn a_time_past_the_last_record_places_at_the_end() {
    let at = ResetTarget::Timestamp(1_700_000_000_000);

    assert_eq!(at.place(Some(30), MARKS, Some(20)), Some(20));
    assert_eq!(at.place(Some(30), MARKS, None), Some(50));
}
