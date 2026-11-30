use bytes::Bytes;

use super::*;

#[test]
fn empty_source_is_no_filter() {
    assert_eq!(CompiledFilter::contains("  "), Ok(None));
}

#[test]
fn filters_are_equal_by_their_trimmed_source() {
    assert_eq!(
        CompiledFilter::contains("failed"),
        CompiledFilter::contains(" failed ")
    );
    assert_ne!(
        CompiledFilter::contains("failed"),
        CompiledFilter::contains("shipped")
    );
}

#[test]
fn a_substring_filter_answers_from_unframed_bytes() {
    let filter = CompiledFilter::contains("FAILED").unwrap().expect("needle");
    let unframed = |bytes: &'static [u8]| RawField {
        bytes,
        framed: false,
    };

    assert_eq!(
        filter.on_raw(
            Some(unframed(b"ord_1")),
            Some(unframed(br#"{"s":"failed"}"#))
        ),
        Verdict::Pass,
        "case folds on both sides"
    );
    assert_eq!(
        filter.on_raw(Some(unframed(b"ord_1")), Some(unframed(b"{}"))),
        Verdict::Fail
    );
    assert_eq!(filter.on_raw(None, None), Verdict::Fail);
}

#[test]
fn a_framed_payload_defers_the_substring_match_to_the_decode() {
    let filter = CompiledFilter::contains("failed").unwrap().expect("needle");
    let framed = RawField {
        bytes: b"\0\0\0\0\x07binary",
        framed: true,
    };

    assert_eq!(
        filter.on_raw(
            Some(RawField {
                bytes: b"ord_1",
                framed: false
            }),
            Some(framed)
        ),
        Verdict::NeedsPayload
    );
    assert_eq!(
        filter.on_raw(
            Some(RawField {
                bytes: b"failed-key",
                framed: false
            }),
            Some(framed)
        ),
        Verdict::Pass,
        "an unframed key that already matches short-circuits the decode"
    );
}

#[test]
fn a_substring_filter_matches_decoded_text() {
    let filter = CompiledFilter::contains("FAILED").unwrap().expect("needle");
    let decoded = DecodedPayload::decoded(
        Bytes::from_static(b"\0\0\0\0\x07"),
        serde_json::json!({"status": "failed"}),
    );

    assert!(filter.on_payload(None, Some(&decoded)));
    assert!(!filter.on_payload(None, None));
}
