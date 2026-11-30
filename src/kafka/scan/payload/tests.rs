use super::*;
use schemreg::encode_wire_format;

fn framed(id: u32, body: &[u8]) -> Bytes {
    encode_wire_format(id, body)
}

#[test]
fn raw_payloads_render_their_bytes_lossily() {
    let payload = DecodedPayload::raw(Bytes::from_static(b"ord_1"));

    assert_eq!(payload.text(), "ord_1");
    assert_eq!(payload.wire_schema_id(), None);
    assert!(payload.json().is_none());
}

#[test]
fn a_framed_payload_reports_its_wire_schema_id_even_undecoded() {
    let payload = DecodedPayload::raw(framed(7, b"junk"));

    assert_eq!(payload.wire_schema_id(), Some(7));
}

#[test]
fn decoded_payloads_render_from_json_once() {
    let payload =
        DecodedPayload::decoded(framed(7, b"..."), serde_json::json!({"status": "FAILED"}));

    assert_eq!(payload.text(), r#"{"status":"FAILED"}"#);
    assert!(std::ptr::eq(payload.text(), payload.text()));
    assert_eq!(payload.into_text(), r#"{"status":"FAILED"}"#);
}

#[test]
fn only_framed_bytes_or_a_fallback_id_need_a_registry() {
    assert!(!needs_decode(b"plain", None));
    assert!(needs_decode(b"plain", Some(7)));
    assert!(needs_decode(&framed(7, b"body"), None));
    assert!(!needs_decode(&[0, 1, 2], None), "too short to be a frame");
}

#[test]
fn a_guid_framed_payload_is_decodable_without_a_numeric_id() {
    let guid: schemreg::SchemaGuid = "550e8400-e29b-41d4-a716-446655440000".parse().unwrap();
    let raw = encode_wire_format(guid, b"body");

    assert!(needs_decode(&raw, None));
    assert_eq!(framed_schema_id(&raw), None);
}

#[test]
fn a_tree_is_dropped_only_once_its_text_is_rendered() {
    let mut payload =
        DecodedPayload::decoded(framed(7, b"..."), serde_json::json!({"status": "FAILED"}));

    payload.drop_tree_if_rendered();
    assert!(payload.json().is_some(), "nothing rendered yet");

    assert_eq!(payload.text(), r#"{"status":"FAILED"}"#);
    payload.drop_tree_if_rendered();
    assert!(payload.json().is_none());
    assert_eq!(payload.into_text(), r#"{"status":"FAILED"}"#);
}

#[test]
fn redacting_a_payload_drops_its_bytes_and_its_tree() {
    let mut payload =
        DecodedPayload::decoded(framed(7, b"..."), serde_json::json!({"pan": "4111"}));
    assert_eq!(payload.text(), r#"{"pan":"4111"}"#);

    payload.redact_with("***".to_owned());

    assert_eq!(payload.text(), "***");
    assert!(payload.json().is_none());
    assert!(payload.bytes().is_empty());
    assert_eq!(
        payload.wire_schema_id(),
        Some(7),
        "metadata still describes the wire record"
    );
}

#[test]
fn mutating_the_tree_invalidates_an_already_rendered_text() {
    let mut payload =
        DecodedPayload::decoded(framed(7, b"..."), serde_json::json!({"pan": "4111"}));
    assert_eq!(payload.text(), r#"{"pan":"4111"}"#);

    payload.edit_json().expect("tree")["pan"] = serde_json::json!("***");

    assert_eq!(payload.text(), r#"{"pan":"***"}"#);
}

#[test]
fn only_text_that_is_the_payload_bytes_is_verbatim() {
    let plain = DecodedPayload::raw(Bytes::from_static(b"ord_1"));
    assert!(plain.is_verbatim());
    assert_eq!(plain.text(), "ord_1");
    assert!(
        plain.is_verbatim(),
        "rendering plain bytes keeps them verbatim"
    );

    assert!(!DecodedPayload::raw(Bytes::from_static(&[0xff, 0x01])).is_verbatim());

    let mut decoded = DecodedPayload::decoded(framed(7, b"..."), serde_json::json!({"total": 42}));
    assert!(!decoded.is_verbatim());
    assert_eq!(decoded.text(), r#"{"total":42}"#);
    decoded.drop_tree_if_rendered();
    assert!(
        !decoded.is_verbatim(),
        "the rendered tree is not the wire bytes"
    );

    let mut redacted = DecodedPayload::raw(Bytes::from_static(b"ord_1"));
    redacted.redact_with("***".to_owned());
    assert!(!redacted.is_verbatim());
}
