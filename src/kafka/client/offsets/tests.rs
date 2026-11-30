use super::*;

fn broker(code: ErrorCode, message: &str) -> Result<i64, KrafkaError> {
    Err(KrafkaError::broker(code, message))
}

fn denied() -> Result<i64, KrafkaError> {
    broker(ErrorCode::TopicAuthorizationFailed, "denied")
}

fn unknown() -> Result<i64, KrafkaError> {
    broker(ErrorCode::UnknownTopicOrPartition, "unknown")
}

#[test]
fn log_offsets_keep_a_failed_partition_apart_from_an_unknown_one() {
    let listed = || {
        [
            ("orders".into(), 0, Ok(0)),
            ("orders".into(), 1, Ok(12)),
            ("payments".into(), 0, unknown()),
        ]
    };
    let answered = HashMap::from_iter([("orders".into(), HashMap::from_iter([(0, 0), (1, 12)]))]);

    assert_eq!(
        log_offsets(listed()).complete().expect("no failure"),
        answered
    );

    let failed = || listed().into_iter().chain([("orders".into(), 2, denied())]);
    assert_eq!(log_offsets(failed()).found(), answered);
    assert!(log_offsets(failed()).complete().is_err());
}

#[test]
fn time_offsets_tell_no_record_from_a_failed_lookup() {
    let offsets = time_offsets([
        ("orders".into(), 0, Ok(12)),
        ("orders".into(), 1, unknown()),
        (
            "orders".into(),
            2,
            broker(ErrorCode::OffsetNotAvailable, NO_RECORD),
        ),
    ])
    .expect("time offsets");
    assert_eq!(offsets, HashMap::from_iter([(0, Some(12)), (2, None)]));

    for failure in [
        denied(),
        broker(ErrorCode::OffsetNotAvailable, "OffsetNotAvailable"),
    ] {
        let failed = time_offsets([("orders".into(), 0, Ok(12)), ("orders".into(), 1, failure)]);
        assert!(failed.is_err(), "{failed:?}");
    }
}
