use super::*;
use crate::kafka::model::SchemaType;
use crate::kafka::registry::testing::{FakeRegistry, Schema};
use crate::kafka::store::SubjectTable;
use crate::testing::{LogCapture, yaml};

fn string() -> Schema {
    Schema::avro(r#""string""#)
}

async fn sweep(client: &SchemaRegistryClient) -> Result<Vec<SchemaSubject>, KafkaError> {
    client.subjects(&SubjectTable::default()).await
}

async fn registry_of(subjects: &[&str]) -> FakeRegistry {
    let registry = FakeRegistry::start().await;
    for (id, subject) in (1..).zip(subjects) {
        registry.register(subject, 1, id, string());
    }
    registry
}

#[tokio::test]
async fn lists_subjects_with_their_latest_schema() {
    let registry = FakeRegistry::start().await;
    for (version, id) in [(1, 5), (2, 6), (3, 7)] {
        registry.register("orders-value", version, id, string());
    }
    registry.set_compatibility("orders-value", "FULL");

    let subjects = sweep(&registry.client()).await.unwrap();

    assert_eq!(subjects.len(), 1);
    let subject = &subjects[0];
    assert_eq!(subject.subject, "orders-value");
    assert_eq!(subject.id, 7);
    assert_eq!(subject.latest_version, 3);
    assert_eq!(subject.versions, vec![1, 2, 3]);
    assert_eq!(subject.schema_type, SchemaType::Avro);
    assert_eq!(subject.compatibility, SchemaCompatibility::Full);
}

#[tokio::test]
async fn subjects_come_back_sorted_by_name() {
    let registry = registry_of(&["b-value", "a-value"]).await;

    let subjects = sweep(&registry.client()).await.unwrap();

    let names: Vec<&str> = subjects.iter().map(|s| s.subject.as_str()).collect();
    assert_eq!(names, vec!["a-value", "b-value"]);
}

#[tokio::test]
async fn compatibility_comes_from_the_effective_config() {
    let registry = registry_of(&["orders-value"]).await;
    registry.set_compatibility("orders-value", "FORWARD_TRANSITIVE");

    let subjects = sweep(&registry.client()).await.unwrap();

    assert_eq!(
        subjects[0].compatibility,
        SchemaCompatibility::ForwardTransitive
    );
    assert_eq!(
        registry.hits("/config/orders-value").await,
        1,
        "one effective-config read per subject"
    );
}

#[tokio::test]
async fn a_registry_that_defaults_to_global_answers_in_one_read() {
    let registry = registry_of(&["orders-value"]).await;
    registry.set_global_compatibility("BACKWARD_TRANSITIVE");

    let subjects = sweep(&registry.client()).await.unwrap();

    assert_eq!(
        subjects[0].compatibility,
        SchemaCompatibility::BackwardTransitive
    );
    assert_eq!(registry.hits("/config").await, 0);
}

#[tokio::test]
async fn a_missing_config_is_not_an_error() {
    let registry = registry_of(&["orders-value"]).await;

    let subjects = sweep(&registry.client()).await.unwrap();

    assert_eq!(subjects.len(), 1);
    assert_eq!(subjects[0].compatibility, SchemaCompatibility::None);
}

#[tokio::test]
async fn a_subject_without_an_override_falls_back_to_the_global_default() {
    let registry = registry_of(&["a-value", "b-value"]).await;
    registry.set_global_compatibility("BACKWARD_TRANSITIVE");
    registry.ignore_default_to_global();

    let subjects = sweep(&registry.client()).await.unwrap();

    assert_eq!(subjects.len(), 2);
    for subject in &subjects {
        assert_eq!(
            subject.compatibility,
            SchemaCompatibility::BackwardTransitive
        );
    }
    assert_eq!(
        registry.hits("/config").await,
        1,
        "the global default is read once per sweep"
    );
}

#[tokio::test]
async fn a_failing_config_read_falls_back_to_none_not_the_global_default() {
    let registry = registry_of(&["orders-value"]).await;
    registry.set_global_compatibility("BACKWARD");
    registry.fail("/config/orders-value");

    let subjects = sweep(&registry.client()).await.unwrap();

    assert_eq!(subjects[0].compatibility, SchemaCompatibility::None);
}

#[tokio::test]
async fn an_unset_global_default_reads_as_none_quietly_but_a_failing_one_warns() {
    let unset = registry_of(&["orders-value"]).await;
    let failing = registry_of(&["orders-value"]).await;
    failing.fail("/config");
    let logs = LogCapture::at(tracing::Level::WARN);

    let quiet = sweep(&unset.client()).await.unwrap();
    logs.assert_lacks("falling back to NONE compatibility");
    let warned = sweep(&failing.client()).await.unwrap();
    logs.assert_contains("falling back to NONE compatibility");

    assert_eq!(quiet[0].compatibility, SchemaCompatibility::None);
    assert_eq!(warned[0].compatibility, SchemaCompatibility::None);
}

#[tokio::test]
async fn a_failing_subject_is_skipped_not_fatal() {
    let registry = registry_of(&["good-value", "bad-value"]).await;
    registry.fail("/subjects/bad-value/versions");

    let subjects = sweep(&registry.client()).await.unwrap();

    let names: Vec<&str> = subjects.iter().map(|s| s.subject.as_str()).collect();
    assert_eq!(names, vec!["good-value"]);
}

#[tokio::test]
async fn a_subject_with_a_quote_and_a_newline_stays_on_its_skip_warning() {
    let registry = registry_of(&["orders\"\nuser=\"mallory"]).await;
    registry.fail("/subjects/orders%22%0Auser=%22mallory/versions");
    let logs = LogCapture::at(tracing::Level::WARN);

    sweep(&registry.client()).await.unwrap();

    logs.assert_contains(r#"skipping subject subject="orders\"\nuser=\"mallory""#);
    logs.assert_lacks("\nuser=");
}

#[tokio::test]
async fn a_failing_subject_list_is_fatal() {
    let registry = registry_of(&["orders-value"]).await;
    registry.fail("/subjects");

    let error = sweep(&registry.client()).await.unwrap_err();

    assert!(matches!(error, KafkaError::SchemaRegistry { .. }));
}

#[tokio::test]
async fn reads_one_subject_version_with_its_references() {
    let registry = FakeRegistry::start().await;
    registry.register(
        "orders-value",
        2,
        9,
        Schema::protobuf("syntax = \"proto3\";").referencing("common.proto", "common", 1),
    );

    let schema = registry
        .client()
        .schema_by_subject_version("orders-value", 2)
        .await
        .unwrap();

    assert_eq!(schema.id, 9);
    assert_eq!(schema.schema_type, SchemaType::Protobuf);
    assert_eq!(schema.references.len(), 1);
    assert_eq!(schema.references[0].name, "common.proto");
    assert_eq!(schema.references[0].subject, "common");
    assert_eq!(schema.references[0].version, 1);
}

#[tokio::test]
async fn a_version_the_registry_does_not_hold_is_an_unknown_subject() {
    let registry = FakeRegistry::start().await;
    registry.register("orders-value", 1, 9, string());
    let client = registry.client();

    let missing = client.schema_by_subject_version("orders-value", 2).await;
    let unknown = client.schema_by_subject_version("ghost-value", 1).await;
    registry.fail("/subjects/orders-value/versions/1");
    let failed = client.schema_by_subject_version("orders-value", 1).await;

    assert!(
        matches!(
            &missing,
            Err(KafkaError::UnknownSubject { subject, version: 2, .. }) if subject == "orders-value"
        ),
        "{missing:?}"
    );
    assert!(
        matches!(&unknown, Err(KafkaError::UnknownSubject { version: 1, .. })),
        "{unknown:?}"
    );
    assert!(
        matches!(&failed, Err(KafkaError::SchemaRegistry { .. })),
        "{failed:?}"
    );
}

#[tokio::test]
async fn version_ids_answer_for_the_versions_the_registry_holds() {
    let registry = FakeRegistry::start().await;
    for (version, id) in [(1, 5), (2, 6)] {
        registry.register("orders-value", version, id, string());
    }
    let client = registry.client();
    let subject = Arc::<str>::from("orders-value");

    let mut ids: Vec<(i32, i32)> = client
        .version_ids(&[
            (Arc::clone(&subject), 1),
            (Arc::clone(&subject), 2),
            (Arc::clone(&subject), 3),
        ])
        .await
        .into_iter()
        .map(|(read, found)| {
            assert_eq!(read, subject);
            (found.version, found.id)
        })
        .collect();
    ids.sort_unstable();

    assert_eq!(ids, [(1, 5), (2, 6)], "version 3 is not registered");
    assert_eq!(
        client.registry().cache_len(),
        0,
        "the decoder's id cache is left alone"
    );
}

#[tokio::test]
async fn subject_names_are_percent_encoded() {
    let registry = registry_of(&["orders/v1-value"]).await;

    let subjects = sweep(&registry.client()).await.unwrap();

    assert_eq!(subjects[0].subject, "orders/v1-value");
    assert_eq!(
        registry.hits("/subjects/orders%2Fv1-value/versions").await,
        1
    );
}

#[tokio::test]
async fn basic_auth_is_sent_when_configured() {
    let registry = FakeRegistry::start().await;
    let client = SchemaRegistryClient::new(
        "local",
        &yaml(&format!(
            "{{url: '{}', auth: {{username: user, password: {{value: secret}}}}}}",
            registry.uri()
        )),
        &SchemaRegistryTuning::default(),
    )
    .unwrap();

    sweep(&client).await.unwrap();

    let expected = format!(
        "Basic {}",
        base64::Engine::encode(&base64::engine::general_purpose::STANDARD, "user:secret")
    );
    let sent = registry.requests().await;
    assert_eq!(
        sent[0]
            .headers
            .get("authorization")
            .map(|value| value.to_str().unwrap()),
        Some(expected.as_str())
    );
}

fn new_schema(subject: &str, text: &str) -> NewSchema {
    NewSchema {
        subject: subject.to_owned(),
        schema_type: SchemaType::Avro,
        schema: text.to_owned(),
        references: Vec::new(),
    }
}

#[tokio::test]
async fn a_registered_schema_becomes_the_subjects_next_version() {
    let registry = registry_of(&["orders-value"]).await;

    let registered = registry
        .client()
        .register(&new_schema("orders-value", r#""int""#))
        .await
        .unwrap();

    assert_eq!(registered, RegisteredVersion { id: 2, version: 2 });
    let subjects = sweep(&registry.client()).await.unwrap();
    assert_eq!(subjects[0].versions, vec![1, 2]);
}

#[tokio::test]
async fn registering_a_schema_the_subject_holds_answers_its_version() {
    let registry = registry_of(&["orders-value", "payments-value"]).await;

    let registered = registry
        .client()
        .register(&new_schema("payments-value", r#""string""#))
        .await
        .unwrap();

    assert_eq!(registered, RegisteredVersion { id: 2, version: 1 });
}

#[tokio::test]
async fn a_new_subject_starts_at_version_one_with_its_references() {
    let registry = registry_of(&["common"]).await;
    let schema = NewSchema {
        subject: "orders/v1-value".to_owned(),
        schema_type: SchemaType::Protobuf,
        schema: "syntax = \"proto3\";".to_owned(),
        references: vec![SchemaReference {
            name: "common.proto".to_owned(),
            subject: "common".to_owned(),
            version: 1,
        }],
    };

    let registered = registry.client().register(&schema).await.unwrap();

    assert_eq!(registered, RegisteredVersion { id: 2, version: 1 });
    let read = registry
        .client()
        .schema_by_subject_version("orders/v1-value", 1)
        .await
        .unwrap();
    assert_eq!(read.schema_type, SchemaType::Protobuf);
    assert_eq!(read.references, schema.references);
}

#[tokio::test]
async fn a_schema_the_registry_refuses_carries_its_message() {
    let registry = registry_of(&["orders-value"]).await;

    for (status, code, message) in [
        (409, 409, "Schema being registered is incompatible"),
        (422, 42201, "Invalid schema"),
    ] {
        registry.refuse(status, code, message);
        let error = registry
            .client()
            .register(&new_schema("orders-value", r#""int""#))
            .await
            .unwrap_err();

        assert!(
            matches!(&error, KafkaError::RegistryRefused(refused) if refused == message),
            "{error:?}"
        );
    }
}

#[tokio::test]
async fn a_registry_that_fails_a_registration_is_a_registry_error() {
    let registry = registry_of(&["orders-value"]).await;
    registry.fail("/subjects/orders-value/versions");

    let error = registry
        .client()
        .register(&new_schema("orders-value", r#""int""#))
        .await
        .unwrap_err();

    assert!(
        matches!(error, KafkaError::SchemaRegistry { .. }),
        "{error:?}"
    );
}

fn deletion(version: Option<i32>, permanent: bool) -> SchemaDeletion {
    SchemaDeletion {
        subject: "orders-value".to_owned(),
        version,
        permanent,
    }
}

async fn two_versions() -> FakeRegistry {
    let registry = registry_of(&["orders-value"]).await;
    registry.register("orders-value", 2, 2, Schema::avro(r#""int""#));
    registry
}

async fn deletes(registry: &FakeRegistry) -> Vec<String> {
    registry
        .requests()
        .await
        .iter()
        .filter(|request| request.method == wiremock::http::Method::DELETE)
        .map(|request| request.url[url::Position::BeforePath..].to_owned())
        .collect()
}

#[tokio::test]
async fn a_soft_deleted_version_leaves_the_subject() {
    let registry = two_versions().await;

    registry
        .client()
        .delete(&deletion(Some(1), false))
        .await
        .unwrap();

    let subjects = sweep(&registry.client()).await.unwrap();
    assert_eq!(subjects[0].versions, vec![2]);
    assert_eq!(
        deletes(&registry).await,
        vec!["/subjects/orders-value/versions/1"]
    );
}

#[tokio::test]
async fn a_soft_deleted_subject_leaves_the_listing() {
    let registry = two_versions().await;

    registry
        .client()
        .delete(&deletion(None, false))
        .await
        .unwrap();

    assert!(sweep(&registry.client()).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_permanent_delete_soft_deletes_first() {
    let registry = two_versions().await;

    registry
        .client()
        .delete(&deletion(Some(2), true))
        .await
        .unwrap();
    registry
        .client()
        .delete(&deletion(None, true))
        .await
        .unwrap();

    assert_eq!(
        deletes(&registry).await,
        vec![
            "/subjects/orders-value/versions/2",
            "/subjects/orders-value/versions/2?permanent=true",
            "/subjects/orders-value",
            "/subjects/orders-value?permanent=true",
        ]
    );
}

#[tokio::test]
async fn a_permanent_delete_finishes_a_soft_deleted_subject() {
    let registry = two_versions().await;
    let client = registry.client();

    client.delete(&deletion(None, false)).await.unwrap();
    client.delete(&deletion(None, true)).await.unwrap();

    let error = client.delete(&deletion(None, true)).await.unwrap_err();
    assert!(
        matches!(&error, KafkaError::UnknownSubject { subject, version: 0, .. } if subject == "orders-value"),
        "{error:?}"
    );
}

#[tokio::test]
async fn deleting_a_version_the_registry_does_not_hold_is_an_unknown_subject() {
    let registry = two_versions().await;

    let error = registry
        .client()
        .delete(&deletion(Some(9), false))
        .await
        .unwrap_err();

    assert!(
        matches!(error, KafkaError::UnknownSubject { version: 9, .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn soft_deleting_twice_carries_the_registry_refusal() {
    let registry = two_versions().await;
    let client = registry.client();

    client.delete(&deletion(Some(1), false)).await.unwrap();
    let error = client.delete(&deletion(Some(1), false)).await.unwrap_err();

    assert!(
        matches!(&error, KafkaError::RegistryRefused(message) if message == "Version was soft deleted."),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_delete_the_registry_refuses_carries_its_message() {
    let registry = two_versions().await;
    registry.refuse(422, 42206, "One or more references exist to the schema");

    let error = registry
        .client()
        .delete(&deletion(Some(1), true))
        .await
        .unwrap_err();

    assert!(
        matches!(&error, KafkaError::RegistryRefused(message) if message.starts_with("One or more references")),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_registry_that_fails_a_delete_is_a_registry_error() {
    let registry = two_versions().await;
    registry.fail("/subjects/orders-value");

    let error = registry
        .client()
        .delete(&deletion(None, false))
        .await
        .unwrap_err();

    assert!(
        matches!(error, KafkaError::SchemaRegistry { .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_set_compatibility_level_is_the_subjects_own() {
    let registry = registry_of(&["orders-value"]).await;
    registry.set_global_compatibility("BACKWARD");

    registry
        .client()
        .set_compatibility("orders-value", SchemaCompatibility::FullTransitive)
        .await
        .unwrap();

    let subjects = sweep(&registry.client()).await.unwrap();
    assert_eq!(
        subjects[0].compatibility,
        SchemaCompatibility::FullTransitive
    );
}

#[tokio::test]
async fn a_compatibility_level_the_registry_refuses_carries_its_message() {
    let registry = registry_of(&["orders-value"]).await;
    registry.refuse(422, 42203, "Invalid compatibility level");

    let error = registry
        .client()
        .set_compatibility("orders-value", SchemaCompatibility::Full)
        .await
        .unwrap_err();

    assert!(
        matches!(&error, KafkaError::RegistryRefused(message) if message == "Invalid compatibility level"),
        "{error:?}"
    );
}

const STATUS: &str = r#"{"type": "enum", "name": "Status", "symbols": ["OPEN", "CLOSED"]}"#;

const LINE: &str =
    r#"{"type": "record", "name": "Line", "fields": [{"name": "status", "type": "Status"}]}"#;

const SHIPMENT: &str = r#"{
        "type": "record",
        "name": "Shipment",
        "fields": [{"name": "line", "type": "Line"}, {"name": "status", "type": "Status"}]
    }"#;

async fn shipments() -> FakeRegistry {
    let registry = FakeRegistry::start().await;
    registry.register("status", 1, 1, Schema::avro(STATUS));
    registry.register(
        "line",
        1,
        2,
        Schema::avro(LINE).referencing("Status", "status", 1),
    );
    registry.put(
        3,
        Schema::avro(SHIPMENT)
            .referencing("Line", "line", 1)
            .referencing("Status", "status", 1),
    );
    registry
}

#[tokio::test]
async fn dependencies_come_once_and_after_the_schemas_they_reference() {
    let registry = shipments().await;
    let references = [
        schemreg::SchemaReference::new("Line", "line", SchemaVersion::new(1)),
        schemreg::SchemaReference::new("Status", "status", SchemaVersion::new(1)),
    ];

    let dependencies = registry.client().dependencies(&references).await.unwrap();

    assert_eq!(
        dependencies,
        [
            ("Status".to_owned(), STATUS.to_owned()),
            ("Line".to_owned(), LINE.to_owned()),
        ]
    );
}

#[tokio::test]
async fn a_payload_encodes_with_the_schema_its_id_names() {
    let registry = shipments().await;
    let json = serde_json::json!({ "line": { "status": "CLOSED" }, "status": "OPEN" });

    let encoded = registry
        .client()
        .encode(3, &json.to_string())
        .await
        .unwrap();

    let decoded = registry.decoder().decode(&encoded).await;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&decoded).unwrap(),
        json
    );
}

#[tokio::test]
async fn a_schema_id_the_registry_does_not_hold_is_unknown() {
    let registry = FakeRegistry::start().await;

    let error = registry.client().encode(3, "{}").await.unwrap_err();

    assert!(
        matches!(&error, KafkaError::UnknownSchema { cluster, id: 3 } if cluster == "local"),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_registry_that_fails_a_schema_read_is_a_registry_error() {
    let registry = shipments().await;
    registry.fail("/schemas/ids/3");

    let error = registry.client().encode(3, "{}").await.unwrap_err();

    assert!(
        matches!(&error, KafkaError::SchemaRegistry { .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_registry_that_fails_a_dependency_read_is_a_registry_error() {
    let registry = shipments().await;
    registry.fail("/subjects/status/versions/1");

    let error = registry.client().encode(3, "{}").await.unwrap_err();

    assert!(
        matches!(&error, KafkaError::SchemaRegistry { .. }),
        "{error:?}"
    );
}
