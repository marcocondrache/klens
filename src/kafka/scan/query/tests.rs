use super::*;

fn unix_datetime(ms: i64) -> Timestamp {
    Timestamp::from_millisecond(ms).unwrap_or(Timestamp::UNIX_EPOCH)
}

#[test]
fn rejects_from_after_to() {
    let early = unix_datetime(1);
    let late = unix_datetime(2);

    assert!(TimestampRange::new(Some(late), Some(early)).is_err());
    assert!(TimestampRange::new(Some(early), Some(early)).is_ok());
    assert!(TimestampRange::new(Some(early), None).is_ok());
    assert!(TimestampRange::new(None, Some(early)).is_ok());
}

#[test]
fn maps_inclusive_bounds_to_kafka_seek_times() {
    let start = Some(unix_datetime(10));
    let end = Some(unix_datetime(20));

    let both = TimestampRange::new(start, end).unwrap();
    assert_eq!(both.start_seek(), Some(10));
    assert_eq!(both.end_seek(), Some(21));

    let from = TimestampRange::new(start, None).unwrap();
    assert_eq!(from.start_seek(), Some(10));
    assert_eq!(from.end_seek(), None);

    let to = TimestampRange::new(None, end).unwrap();
    assert_eq!(to.start_seek(), None);
    assert_eq!(to.end_seek(), Some(21));
}
