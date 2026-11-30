use apache_avro::Schema as AvroSchema;
use apache_avro::types::{Record, Value as AvroValue};
use apache_avro::writer::datum::GenericDatumWriter;
use schemreg::{encode_protobuf_wire_format, encode_wire_format};

use super::*;
use crate::config::SchemaRegistryTuning;
use crate::kafka::registry::testing::{FakeRegistry, Schema};
use crate::kafka::scan::filter::CompiledFilter;
use crate::kafka::scan::payload::DecodedPayload;
use crate::testing::LogCapture;

fn decode_bytes(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

const ORDER_SCHEMA: &str = r#"{
        "type": "record",
        "name": "Order",
        "fields": [
            {"name": "orderId", "type": "string"},
            {"name": "amount", "type": "long"}
        ]
    }"#;

const STATUS_SCHEMA: &str = r#"{
        "type": "enum",
        "name": "Status",
        "symbols": ["OPEN", "CLOSED"]
    }"#;

const ORDER_WITH_STATUS: &str = r#"{
        "type": "record",
        "name": "TaggedOrder",
        "fields": [
            {"name": "status", "type": "Status"}
        ]
    }"#;

const ORDER_PROTO: &str = r#"
        syntax = "proto3";
        message Order {
            string order_id = 1;
            int64 amount = 2;
        }
        message Wrapper {
            message Inner {
                string name = 1;
            }
        }
        message Count {
            int32 n = 1;
        }
    "#;

const STATUS_PROTO: &str = r#"
        syntax = "proto3";
        package common;
        message Status {
            string code = 1;
        }
    "#;

const TAGGED_ORDER_PROTO: &str = r#"
        syntax = "proto3";
        import "common.proto";
        message TaggedOrder {
            common.Status status = 1;
        }
    "#;

fn frame(schema_id: u32, payload: &[u8]) -> Vec<u8> {
    encode_wire_format(schema_id, payload).to_vec()
}

fn proto_frame(schema_id: u32, indexes: &[u32], payload: &[u8]) -> Vec<u8> {
    encode_protobuf_wire_format(schema_id, indexes, payload).to_vec()
}

fn encode_avro(schema: &str, build: impl FnOnce(&AvroSchema, &mut Record<'_>)) -> Vec<u8> {
    let parsed = AvroSchema::parse_str(schema).unwrap();
    let mut record = Record::new(&parsed).unwrap();
    build(&parsed, &mut record);
    write_avro(&parsed, record)
}

fn write_avro(schema: &AvroSchema, value: impl Into<AvroValue>) -> Vec<u8> {
    GenericDatumWriter::builder(schema)
        .build()
        .unwrap()
        .write_value_to_vec(value)
        .unwrap()
}

fn matches_orderid(value: &DecodedPayload) -> bool {
    CompiledFilter::contains("orderid")
        .unwrap()
        .unwrap()
        .on_payload(None, Some(value))
}

async fn decode_batch(decoder: &PayloadDecoder, slots: &mut [PayloadSlot]) {
    decoder.resolve(slots).await.decode(slots);
}

async fn decode_payload(decoder: &PayloadDecoder, bytes: &[u8]) -> DecodedPayload {
    let mut slots = [PayloadSlot::new(Bytes::copy_from_slice(bytes), None)];
    decode_batch(decoder, &mut slots).await;
    let [slot] = slots;
    slot.take()
}

#[test]
fn parses_confluent_frame() {
    let bytes = frame(12, b"datum");
    let slot = PayloadSlot::new(Bytes::from(bytes), None);
    let parsed = Framing::of(&slot).unwrap();
    assert_eq!(parsed.key, 12u32);
    assert!(parsed.has_wire_prefix);
    assert_eq!(&slot.raw[parsed.payload_start..], b"datum");
}

#[test]
fn parses_a_schema_guid_frame() {
    let guid: schemreg::SchemaGuid = "550e8400-e29b-41d4-a716-446655440000".parse().unwrap();
    let slot = PayloadSlot::new(encode_wire_format(guid, b"datum"), None);
    let parsed = Framing::of(&slot).unwrap();

    assert_eq!(parsed.key, SchemaKey::Guid(guid));
    assert!(parsed.has_wire_prefix);
    assert_eq!(&slot.raw[parsed.payload_start..], b"datum");
}

#[test]
fn rejects_short_or_non_magic_frames() {
    for bytes in [vec![0, 0, 0, 1], b"hello".to_vec(), Vec::new()] {
        let slot = PayloadSlot::new(Bytes::from(bytes), None);
        assert!(Framing::of(&slot).is_none());
    }
}

#[test]
fn an_override_frames_unframed_bytes_only() {
    let framed = PayloadSlot::new(Bytes::from(frame(12, b"datum")), Some(99));
    assert_eq!(Framing::of(&framed).unwrap().key, 12u32);

    let bare = PayloadSlot::new(Bytes::from_static(b"datum"), Some(99));
    let framing = Framing::of(&bare).unwrap();
    assert_eq!(framing.key, 99u32);
    assert_eq!(framing.payload_start, 0);
    assert!(!framing.has_wire_prefix);
}

#[tokio::test]
async fn decodes_avro_record_to_json() {
    let registry = FakeRegistry::start().await;
    registry.put(12, Schema::avro(ORDER_SCHEMA));

    let payload = encode_avro(ORDER_SCHEMA, |_, record| {
        record.put("orderId", "abc".to_owned());
        record.put("amount", 42i64);
    });
    let framed = frame(12, &payload);
    let decoded = decode_payload(&registry.decoder(), &framed).await;
    let value = decoded.json().expect("decoded to structured json");

    assert_eq!(value["orderId"], "abc");
    assert_eq!(value["amount"], 42);
    assert!(
        !String::from_utf8_lossy(&framed)
            .to_ascii_lowercase()
            .contains("orderid")
    );
    assert!(matches_orderid(&decoded));
}

#[tokio::test]
async fn decodes_unnamed_avro_schemas_without_references() {
    let registry = FakeRegistry::start().await;
    for (id, schema, value, expected) in [
        (1u32, r#""long""#, AvroValue::Long(42), "42"),
        (2, r#""null""#, AvroValue::Null, "null"),
        (
            3,
            r#"{"type":"array","items":"long"}"#,
            AvroValue::Array(vec![AvroValue::Long(1), AvroValue::Long(2)]),
            "[1,2]",
        ),
    ] {
        registry.put(id, Schema::avro(schema));
        let parsed = AvroSchema::parse_str(schema).unwrap();
        let payload = write_avro(&parsed, value);
        assert_eq!(
            registry.decoder().decode(&frame(id, &payload)).await,
            expected
        );
    }
}

#[tokio::test]
async fn decodes_json_schema_payload() {
    let registry = FakeRegistry::start().await;
    registry.put(7, Schema::json(r#"{"type":"object"}"#));

    let framed = frame(7, br#"{"ok": true}"#);
    let json = registry.decoder().decode(&framed).await;
    assert_eq!(json, r#"{"ok":true}"#);
}

#[tokio::test]
async fn leaves_unframed_payloads_unchanged() {
    let registry = FakeRegistry::start().await;
    let raw = br#"{"plain":true}"#;
    assert_eq!(
        registry.decoder().decode(raw).await,
        String::from_utf8_lossy(raw)
    );
}

#[tokio::test]
async fn falls_back_when_schema_is_missing() {
    let registry = FakeRegistry::start().await;

    let framed = frame(99, b"not-json");
    assert_eq!(
        registry.decoder().decode(&framed).await,
        decode_bytes(&framed)
    );
    assert_eq!(
        registry
            .decoder()
            .decode_failure(&framed, None)
            .await
            .unwrap(),
        DecodeError::missing("schema id not found in registry")
    );
}

#[tokio::test]
async fn a_missing_schema_is_not_re_queried_within_its_ttl() {
    let registry = FakeRegistry::start().await;

    let decoder = registry.decoder();
    let framed = frame(99, b"not-json");
    decoder.decode(&framed).await;
    decoder.decode(&framed).await;

    assert_eq!(registry.hits("/schemas/ids/99").await, 1);
}

#[tokio::test]
async fn falls_back_when_avro_payload_does_not_match_schema() {
    let registry = FakeRegistry::start().await;
    registry.put(12, Schema::avro(ORDER_SCHEMA));
    let framed = frame(12, b"????");
    assert_eq!(
        registry.decoder().decode(&framed).await,
        decode_bytes(&framed)
    );
}

#[tokio::test]
async fn decodes_protobuf_record_to_json() {
    let registry = FakeRegistry::start().await;
    registry.put(3, Schema::protobuf(ORDER_PROTO));

    let framed = proto_frame(3, &[0], b"\x0a\x03abc\x10\x2a");
    let decoded = decode_payload(&registry.decoder(), &framed).await;
    let value = decoded.json().expect("decoded to structured json");

    assert_eq!(value["orderId"], "abc");
    assert_eq!(value["amount"], "42");
    assert!(matches_orderid(&decoded));
}

#[tokio::test]
async fn falls_back_when_protobuf_schema_has_no_messages() {
    let registry = FakeRegistry::start().await;
    registry.put(3, Schema::protobuf("syntax = \"proto3\";"));
    let framed = proto_frame(3, &[0], b"\x08\x01");
    assert_eq!(
        registry.decoder().decode(&framed).await,
        decode_bytes(&framed)
    );
}

#[tokio::test]
async fn an_any_type_url_with_a_newline_stays_on_its_decode_warning() {
    let registry = FakeRegistry::start().await;
    registry.put(
        3,
        Schema::protobuf(
            r#"
                syntax = "proto3";
                import "google/protobuf/any.proto";
                message Envelope {
                    google.protobuf.Any body = 1;
                }
                "#,
        ),
    );
    let framed = proto_frame(3, &[0], b"\x0a\x11\x0a\x0fx\nuser=\"mallory");
    let logs = LogCapture::at(tracing::Level::WARN);

    registry.decoder().decode(&framed).await;

    logs.assert_contains(r#"error="unsupported type url 'x\nuser=\"mallory'"#);
    logs.assert_lacks("\nuser=");
}

#[tokio::test]
async fn a_truncated_protobuf_index_is_a_typed_decode_error() {
    let registry = FakeRegistry::start().await;
    registry.put(3, Schema::protobuf(ORDER_PROTO));
    let framed = frame(3, &[]);
    assert!(matches!(
        registry
            .decoder()
            .decode_failure(&framed, None)
            .await
            .unwrap(),
        DecodeError::Failed(_)
    ));
}

#[tokio::test]
async fn decodes_unframed_protobuf_with_override_schema_id() {
    let registry = FakeRegistry::start().await;
    registry.put(3, Schema::protobuf(ORDER_PROTO));

    let payload = b"\x0a\x03abc\x10\x2a";
    let decoded = registry.decoder().decode_with(payload, Some(3)).await;
    let value: serde_json::Value = serde_json::from_str(&decoded.text).unwrap();
    assert_eq!(value["orderId"], "abc");
    assert_eq!(value["amount"], "42");
    assert_eq!(decoded.wire_schema_id, None);
}

#[tokio::test]
async fn decodes_protobuf_schema_references() {
    let registry = FakeRegistry::start().await;
    registry.put(
        20,
        Schema::protobuf(TAGGED_ORDER_PROTO).referencing("common.proto", "common.proto", 1),
    );
    registry.register("common.proto", 1, 4, Schema::protobuf(STATUS_PROTO));

    let framed = proto_frame(20, &[0], b"\x0a\x06\x0a\x04OPEN");
    let json = registry.decoder().decode(&framed).await;
    let value: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(value["status"]["code"], "OPEN");
}

#[tokio::test]
async fn decodes_unframed_avro_with_override_schema_id() {
    let registry = FakeRegistry::start().await;
    registry.put(12, Schema::avro(ORDER_SCHEMA));

    let payload = encode_avro(ORDER_SCHEMA, |_, record| {
        record.put("orderId", "abc".to_owned());
        record.put("amount", 42i64);
    });
    let decoded = registry.decoder().decode_with(&payload, Some(12)).await;
    let value: serde_json::Value = serde_json::from_str(&decoded.text).unwrap();

    assert_eq!(value["orderId"], "abc");
    assert_eq!(value["amount"], 42);
    assert_eq!(decoded.wire_schema_id, None);
    assert!(
        !decode_bytes(&payload)
            .to_ascii_lowercase()
            .contains("orderid")
    );
}

#[tokio::test]
async fn framed_payload_ignores_override_schema_id() {
    let registry = FakeRegistry::start().await;
    registry.put(12, Schema::avro(ORDER_SCHEMA));
    registry.put(99, Schema::json(r#"{"type":"object"}"#));

    let payload = encode_avro(ORDER_SCHEMA, |_, record| {
        record.put("orderId", "abc".to_owned());
        record.put("amount", 42i64);
    });
    let framed = frame(12, &payload);
    let decoded = registry.decoder().decode_with(&framed, Some(99)).await;
    let value: serde_json::Value = serde_json::from_str(&decoded.text).unwrap();

    assert_eq!(value["orderId"], "abc");
    assert_eq!(decoded.wire_schema_id, Some(12));
}

#[tokio::test]
async fn unframed_override_falls_back_when_payload_does_not_match() {
    let registry = FakeRegistry::start().await;
    registry.put(12, Schema::avro(ORDER_SCHEMA));
    let raw = b"????";
    let decoded = registry.decoder().decode_with(raw, Some(12)).await;
    assert_eq!(decoded.text, decode_bytes(raw));
    assert_eq!(decoded.wire_schema_id, None);
}

#[tokio::test]
async fn unframed_override_falls_back_when_schema_is_missing() {
    let registry = FakeRegistry::start().await;

    let raw = b"not-json";
    let decoded = registry.decoder().decode_with(raw, Some(99)).await;
    assert_eq!(decoded.text, decode_bytes(raw));
    assert_eq!(decoded.wire_schema_id, None);
}

#[tokio::test]
async fn decodes_avro_schema_references() {
    let registry = FakeRegistry::start().await;
    registry.put(
        20,
        Schema::avro(ORDER_WITH_STATUS).referencing("Status", "Status", 1),
    );
    registry.register("Status", 1, 4, Schema::avro(STATUS_SCHEMA));

    let (writer, dependencies) =
        AvroSchema::parse_str_with_list(ORDER_WITH_STATUS, [STATUS_SCHEMA]).unwrap();
    let mut record = Record::new(&writer).unwrap();
    record.put("status", "OPEN");
    let mut schemata: Vec<&AvroSchema> = dependencies.iter().collect();
    schemata.push(&writer);
    let payload = GenericDatumWriter::builder(&writer)
        .schemata(schemata)
        .unwrap()
        .build()
        .unwrap()
        .write_value_to_vec(record)
        .unwrap();

    let json = registry.decoder().decode(&frame(20, &payload)).await;
    let value: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(value["status"], "OPEN");
}

#[tokio::test]
async fn a_batch_resolves_each_schema_id_once() {
    let registry = FakeRegistry::start().await;
    registry.put(12, Schema::avro(ORDER_SCHEMA));

    let decoder = registry.decoder();
    let mut slots: Vec<PayloadSlot> = (0..5)
        .map(|index| {
            let payload = encode_avro(ORDER_SCHEMA, |_, record| {
                record.put("orderId", format!("id-{index}"));
                record.put("amount", index as i64);
            });
            PayloadSlot::new(Bytes::from(frame(12, &payload)), None)
        })
        .collect();

    decode_batch(&decoder, &mut slots).await;

    for (index, slot) in slots.into_iter().enumerate() {
        let value = slot.take().json().expect("decoded").clone();
        assert_eq!(value["orderId"], format!("id-{index}"));
    }
    assert_eq!(
        registry.hits("/schemas/ids/12").await,
        1,
        "every record in the batch shares one resolution"
    );
}

#[tokio::test]
async fn a_resolved_schema_is_not_fetched_again() {
    let registry = FakeRegistry::start().await;
    registry.put(12, Schema::avro(ORDER_SCHEMA));

    let decoder = registry.decoder();
    let payload = encode_avro(ORDER_SCHEMA, |_, record| {
        record.put("orderId", "abc".to_owned());
        record.put("amount", 1i64);
    });
    let framed = frame(12, &payload);

    decode_payload(&decoder, &framed).await;
    decode_payload(&decoder, &framed).await;

    assert_eq!(registry.hits("/schemas/ids/12").await, 1);
}

#[tokio::test]
async fn a_failed_lookup_is_reported_once_per_batch_and_not_retried_within_its_ttl() {
    let registry = FakeRegistry::start().await;
    registry.fail("/schemas/ids/12");
    let logs = LogCapture::at(tracing::Level::WARN);

    let decoder = registry.decoder();
    let framed = Bytes::from(frame(12, b"datum"));
    for batch in 1..=2 {
        let mut slots: Vec<PayloadSlot> = (0..20)
            .map(|_| PayloadSlot::new(framed.clone(), None))
            .collect();
        decode_batch(&decoder, &mut slots).await;

        assert!(slots.iter().all(|slot| slot.json.is_none()));
        assert_eq!(
            logs.count("failed to decode schema registry payload"),
            batch
        );
    }
    assert_eq!(registry.hits("/schemas/ids/12").await, 1);
}

#[tokio::test]
async fn a_failed_lookup_is_retried_after_its_ttl() {
    let registry = FakeRegistry::start().await;
    registry.fail_once("/schemas/ids/7");
    registry.put(7, Schema::json("{}"));
    let decoder = PayloadDecoder::with_ttls(
        registry.client(),
        SchemaRegistryTuning::default().missing_schema_ttl,
        Duration::from_millis(50),
    );
    let framed = frame(7, br#"{"ok":true}"#);

    assert!(matches!(
        decoder.decode_failure(&framed, None).await,
        Some(DecodeError::Failed(_))
    ));
    tokio::time::sleep(Duration::from_millis(100)).await;

    assert_eq!(decoder.decode(&framed).await, r#"{"ok":true}"#);
    assert_eq!(registry.hits("/schemas/ids/7").await, 2);
}
