use super::*;

#[test]
fn round_trips_order_direction_and_offsets() {
    let cursor = RecordCursor::parse("v2:n:f:1:8,0:15").unwrap();

    assert_eq!(cursor.order, RecordOrder::Newest);
    assert_eq!(cursor.direction(), CursorDirection::Forward);
    assert_eq!(
        cursor.remaining,
        Remaining::Before(BTreeMap::from([(0, 15), (1, 8)]))
    );
    assert_eq!(cursor.to_string(), "v2:n:f:0:15,1:8");
    assert_eq!(RecordCursor::parse(&cursor.to_string()).unwrap(), cursor);
}

#[test]
fn every_order_and_direction_round_trips_byte_for_byte() {
    for (token, walk) in [
        ("v2:n:f:0:40,3:7", RecordOrder::Newest),
        ("v2:n:b:0:40,3:7", RecordOrder::Oldest),
        ("v2:o:f:0:40,3:7", RecordOrder::Oldest),
        ("v2:o:b:0:40,3:7", RecordOrder::Newest),
    ] {
        let cursor = RecordCursor::parse(token).unwrap();

        assert_eq!(cursor.walk(), walk, "{token}");
        assert_eq!(cursor.to_string(), token);
    }
}

#[test]
fn an_empty_boundary_list_round_trips() {
    let cursor = RecordCursor::parse("v2:o:b:").unwrap();

    assert_eq!(cursor.remaining, Remaining::Before(BTreeMap::new()));
    assert_eq!(cursor.to_string(), "v2:o:b:");
    assert_eq!(RecordCursor::parse("v2:o:b").unwrap(), cursor);
}

#[test]
fn a_cursor_at_an_offset_keeps_that_offset_in_either_order() {
    assert_eq!(
        RecordCursor::at(RecordOrder::Oldest, 3, 10).to_string(),
        "v2:o:f:3:10"
    );
    assert_eq!(
        RecordCursor::at(RecordOrder::Newest, 3, 10).to_string(),
        "v2:n:f:3:11"
    );
}

#[test]
fn rejects_malformed_cursors() {
    for source in [
        "",
        "0:15",
        "v1:n:f:0:15",
        "v2:x:f:0:15",
        "v2:n:x:0:15",
        "v2:n:f:0-15",
        "v2:n:f:0:15,0:16",
        "v2:n:f:0:-1",
    ] {
        assert_eq!(
            RecordCursor::parse(source).unwrap_err(),
            QueryError::InvalidCursor,
            "{source} should not parse"
        );
    }
}
