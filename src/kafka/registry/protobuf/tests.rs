use super::*;
use schemreg::encode_protobuf_wire_format;

fn indexed(indexes: &[u32], payload: &[u8]) -> Vec<u8> {
    encode_protobuf_wire_format(0u32, indexes, payload)[schemreg::PREFIX_LEN_V0..].to_vec()
}

const ORDER: &str = r#"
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

#[test]
fn encodes_the_first_top_level_message() {
    let codec = ProtobufCodec::compile(ORDER, &[]).unwrap();

    let encoded = codec
        .encode_first(r#"{"order_id": "xyz", "amount": 7}"#)
        .unwrap();

    assert_eq!(encoded, b"\x0a\x03xyz\x10\x07");
}

#[test]
fn encoding_refuses_text_after_the_message() {
    let codec = ProtobufCodec::compile(ORDER, &[]).unwrap();

    let error = codec.encode_first(r#"{"amount": 7} {}"#).unwrap_err();

    assert!(
        matches!(&error, ProtobufError::Json(message) if message.contains("trailing characters")),
        "{error:?}"
    );
}

#[test]
fn compiled_pools_keep_no_source_spans() {
    let codec = ProtobufCodec::compile(ORDER, &[]).unwrap();
    let root = codec.messages.as_deref().unwrap()[0].parent_file();

    assert_eq!(root.file_descriptor_proto().source_code_info, None);
}

#[test]
fn decodes_later_top_level_message() {
    let codec = ProtobufCodec::compile(ORDER, &[]).unwrap();
    let payload = indexed(&[2], b"\x08\x07");
    let json: serde_json::Value = codec.decode_framed(&payload).unwrap();
    assert_eq!(json["n"], 7);
}

#[test]
fn decodes_nested_message() {
    let codec = ProtobufCodec::compile(ORDER, &[]).unwrap();
    let payload = indexed(&[1, 0], b"\x0a\x03xyz");
    let json: serde_json::Value = codec.decode_framed(&payload).unwrap();
    assert_eq!(json["name"], "xyz");
}

#[test]
fn compiles_references_with_escapes_protox_rejects() {
    let validate = r#"
            syntax = "proto2";
            package buf.validate;
            import "google/protobuf/descriptor.proto";
            message Rule {
                optional string expression = 3;
            }
            message StringRules {
                optional bool protobuf_fqn = 37 [(predefined) = {
                    expression: "this.matches('^[A-Za-z_][A-Za-z_0-9]*(\.[A-Za-z_][A-Za-z_0-9]*)*$')"
                }];
            }
            extend google.protobuf.FieldOptions {
                optional Rule predefined = 1160;
            }
        "#;
    let root = r#"
            syntax = "proto3";
            import "buf/validate/validate.proto";
            message Metric {
                string id = 1;
            }
        "#;
    let codec = ProtobufCodec::compile(
        root,
        &[("buf/validate/validate.proto".into(), validate.into())],
    )
    .unwrap();
    let json: serde_json::Value = codec.decode_raw(b"\x0a\x02ab").unwrap();
    assert_eq!(json["id"], "ab");
}

#[test]
fn prefers_bundled_well_known_types_over_registry_copies() {
    let root = r#"
            syntax = "proto3";
            import "google/protobuf/timestamp.proto";
            message Event {
                google.protobuf.Timestamp ts = 1;
            }
        "#;
    let codec = ProtobufCodec::compile(
        root,
        &[(
            "google/protobuf/timestamp.proto".into(),
            "a copy protox cannot compile".into(),
        )],
    )
    .unwrap();

    let json: serde_json::Value = codec.decode_raw(b"\x0a\x02\x08\x01").unwrap();

    assert_eq!(json["ts"], "1970-01-01T00:00:01Z");
}

#[test]
fn drops_the_backslash_only_from_escapes_protox_rejects() {
    assert_eq!(
        drop_unknown_escapes(r#"x = "(\.[a-z]+)\d \\. \" \' \n \x2e \056 .";"#),
        r#"x = "(.[a-z]+)d \\. \" \' \n \x2e \056 .";"#
    );
}

#[test]
fn a_truncated_index_path_is_a_typed_error() {
    let codec = ProtobufCodec::compile(ORDER, &[]).unwrap();
    assert!(matches!(
        codec.decode_framed(&[]).unwrap_err(),
        ProtobufError::Index(_)
    ));
}

#[test]
fn empty_index_path_is_a_typed_error() {
    let codec = ProtobufCodec::compile(ORDER, &[]).unwrap();
    assert_eq!(
        codec.decode_message(&[], b"").unwrap_err(),
        ProtobufError::EmptyIndexPath
    );
}

#[test]
fn out_of_range_index_is_a_typed_error() {
    let codec = ProtobufCodec::compile(ORDER, &[]).unwrap();
    assert_eq!(
        codec.decode_message(&[9], b"").unwrap_err(),
        ProtobufError::IndexOutOfRange {
            index: 9,
            scope: "file"
        }
    );
}
