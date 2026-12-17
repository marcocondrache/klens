use super::*;
use crate::testing::yaml;

fn config(source: &str) -> Obfuscation {
    yaml(source)
}

fn policy(yaml: &str) -> ObfuscationPolicy {
    ObfuscationPolicy::compile(&config(yaml))
}

fn payments() -> ObfuscationPolicy {
    policy(
        "
            secret: {value: 0123456789abcdef0123456789abcdef}
            rules:
              - topics: ['payments.*']
                fields:
                  - path: card.number
                    strategy: hash
                  - path: card.cvv
                    strategy: drop
                  - path: customer.email
                    strategy: mask
            ",
    )
}

fn decoded(json: serde_json::Value) -> Option<DecodedPayload> {
    Some(DecodedPayload::decoded(Bytes::from(json.to_string()), json))
}

fn raw(text: &str) -> Option<DecodedPayload> {
    Some(DecodedPayload::raw(Bytes::from(text.to_owned())))
}

fn value_of(slot: &Option<DecodedPayload>) -> Option<serde_json::Value> {
    slot.as_ref().and_then(DecodedPayload::json).cloned()
}

fn apply(obfuscator: &TopicObfuscator, json: serde_json::Value) -> serde_json::Value {
    let mut slot = decoded(json);
    obfuscator.apply(Field::Value, &mut slot);
    value_of(&slot).expect("value survives")
}

#[test]
fn each_strategy_rewrites_its_own_field_and_leaves_the_rest() {
    let obfuscator = payments().for_topic("payments.authorized").expect("rule");

    let masked = apply(
        &obfuscator,
        serde_json::json!({
            "card": {"number": "4111111111111111", "cvv": "123", "brand": "visa"},
            "customer": {"email": "ada@example.com", "id": 42},
            "amount": 9.5,
        }),
    );

    let number = masked["card"]["number"].as_str().expect("token");
    assert!(number.starts_with("kx:"), "{number}");
    assert_eq!(number.len(), 19);
    assert!(masked["card"].get("cvv").is_none(), "dropped fields vanish");
    assert_eq!(masked["card"]["brand"], "visa");
    assert_eq!(masked["customer"]["email"], "***");
    assert_eq!(masked["customer"]["id"], 42);
    assert_eq!(masked["amount"], 9.5);
}

#[test]
fn a_token_is_the_prefixed_truncated_hmac_of_the_value() {
    let obfuscator = payments().for_topic("payments.authorized").expect("rule");

    let masked = apply(&obfuscator, serde_json::json!({"card": {"number": "4111"}}));

    assert_eq!(masked["card"]["number"], "kx:d1310646e2a90174");
}

#[test]
fn an_array_on_the_path_fans_out_over_its_elements() {
    let obfuscator = policy(
        "
            secret: {value: 0123456789abcdef0123456789abcdef}
            rules:
              - topics: [orders]
                fields:
                  - path: items.sku
                    strategy: mask
            ",
    )
    .for_topic("orders")
    .expect("rule");

    let masked = apply(
        &obfuscator,
        serde_json::json!({
            "items": [{"sku": "a", "qty": 1}, {"sku": "b", "qty": 2}],
        }),
    );

    assert_eq!(masked["items"][0]["sku"], "***");
    assert_eq!(masked["items"][1]["sku"], "***");
    assert_eq!(masked["items"][0]["qty"], 1);
}

#[test]
fn a_root_array_is_walked_element_by_element() {
    let obfuscator = policy(
        "
            secret: {value: 0123456789abcdef0123456789abcdef}
            rules:
              - topics: [orders]
                fields:
                  - path: sku
                    strategy: mask
            ",
    )
    .for_topic("orders")
    .expect("rule");

    let masked = apply(&obfuscator, serde_json::json!([{"sku": "a"}, {"sku": "b"}]));

    assert_eq!(masked, serde_json::json!([{"sku": "***"}, {"sku": "***"}]));
}

#[test]
fn numbers_and_booleans_become_token_strings() {
    let obfuscator = policy(
        "
            secret: {value: 0123456789abcdef0123456789abcdef}
            rules:
              - topics: [orders]
                fields:
                  - path: id
                    strategy: hash
                  - path: vip
                    strategy: mask
            ",
    )
    .for_topic("orders")
    .expect("rule");

    let masked = apply(&obfuscator, serde_json::json!({"id": 42, "vip": true}));

    assert!(masked["id"].as_str().expect("token").starts_with("kx:"));
    assert_eq!(masked["vip"], "***");
}

#[test]
fn a_field_and_a_whole_field_rule_token_a_value_the_same_way() {
    let rules = |body: &str| {
        policy(&format!(
            "
                secret: {{value: 0123456789abcdef0123456789abcdef}}
                rules:
                  - topics: [orders]
                    {body}
                "
        ))
        .for_topic("orders")
        .expect("rule")
    };

    let field = apply(
        &rules("fields: [{path: email, strategy: hash}]"),
        serde_json::json!({"email": "ada@example.com"}),
    );
    let mut whole = raw("ada@example.com");
    rules("key: hash").apply(Field::Key, &mut whole);

    assert_eq!(field["email"], whole.expect("key").into_text().as_str());
}

#[test]
fn a_missing_path_changes_nothing() {
    let obfuscator = payments().for_topic("payments.authorized").expect("rule");
    let original = serde_json::json!({"card": "4111", "note": null});

    assert_eq!(apply(&obfuscator, original.clone()), original);
}

#[test]
fn whole_field_rules_replace_key_and_value_text() {
    let obfuscator = policy(
        "
            secret: {value: 0123456789abcdef0123456789abcdef}
            rules:
              - topics: ['audit.raw']
                key: mask
                value: hash
            ",
    )
    .for_topic("audit.raw")
    .expect("rule");

    let mut key = raw("ada@example.com");
    let mut value = raw("plain text body");
    obfuscator.apply(Field::Key, &mut key);
    obfuscator.apply(Field::Value, &mut value);

    assert_eq!(key.expect("key").into_text(), "***");
    let value = value.expect("value").into_text();
    assert!(value.starts_with("kx:"), "{value}");
}

#[test]
fn dropping_a_whole_field_leaves_no_field_at_all() {
    let obfuscator = policy(
        "
            secret: {value: 0123456789abcdef0123456789abcdef}
            rules:
              - topics: ['audit.raw']
                value: drop
            ",
    )
    .for_topic("audit.raw")
    .expect("rule");

    let mut value = raw("secret body");
    obfuscator.apply(Field::Value, &mut value);

    assert!(value.is_none());
}

#[test]
fn a_value_that_never_decoded_is_masked_when_the_topic_has_field_rules() {
    let obfuscator = payments().for_topic("payments.authorized").expect("rule");

    let mut value = raw(r#"{"card":{"number":"4111111111111111"}}"#);
    obfuscator.apply(Field::Value, &mut value);

    assert_eq!(value.expect("value").into_text(), "***");
}

#[test]
fn a_value_that_never_decoded_is_left_alone_when_the_topic_has_no_field_rules() {
    let obfuscator = policy(
        "
            secret: {value: 0123456789abcdef0123456789abcdef}
            rules:
              - topics: [payments]
                key: mask
            ",
    )
    .for_topic("payments")
    .expect("rule");

    let mut value = raw("unframed bytes");
    obfuscator.apply(Field::Value, &mut value);

    assert_eq!(value.expect("value").into_text(), "unframed bytes");
}

#[test]
fn unparsed_allow_serves_undecodable_values_as_they_are() {
    let obfuscator = policy(
        "
            secret: {value: 0123456789abcdef0123456789abcdef}
            rules:
              - topics: [payments]
                unparsed: allow
                fields:
                  - path: card.number
                    strategy: mask
            ",
    )
    .for_topic("payments")
    .expect("rule");

    let mut value = raw("unframed bytes");
    obfuscator.apply(Field::Value, &mut value);

    assert_eq!(value.expect("value").into_text(), "unframed bytes");
}

#[test]
fn an_undecodable_key_is_left_alone_by_value_field_rules() {
    let obfuscator = payments().for_topic("payments.authorized").expect("rule");

    let mut key = raw("ord_1");
    obfuscator.apply(Field::Key, &mut key);

    assert_eq!(key.expect("key").into_text(), "ord_1");
}

#[test]
fn field_rules_reach_a_decoded_key_too() {
    let obfuscator = payments().for_topic("payments.authorized").expect("rule");

    let mut key = decoded(serde_json::json!({"customer": {"email": "ada@example.com"}}));
    obfuscator.apply(Field::Key, &mut key);

    assert_eq!(value_of(&key).expect("key")["customer"]["email"], "***");
}

fn header(name: &'static str, value: &'static str) -> (&'static str, Option<Bytes>) {
    (name, Some(Bytes::from_static(value.as_bytes())))
}

fn header_values(headers: &Headers) -> Vec<&[u8]> {
    headers
        .iter()
        .map(|(_, value)| value.map(Bytes::as_ref).unwrap_or_default())
        .collect()
}

#[test]
fn configured_headers_are_masked_by_name_in_any_case() {
    let obfuscator = policy(
        "
            secret: {value: 0123456789abcdef0123456789abcdef}
            rules:
              - topics: [orders]
                headers: ['x-user-id']
            ",
    )
    .for_topic("orders")
    .expect("rule");

    let mut headers = Headers::from_iter([
        header("x-user-id", "ada"),
        header("X-User-Id", "grace"),
        header("source", "checkout"),
    ]);
    obfuscator.obfuscate_headers(&mut headers);

    assert_eq!(
        header_values(&headers),
        [b"***".as_slice(), b"***", b"checkout"]
    );
}

#[test]
fn patterns_rewrite_header_values_too() {
    let obfuscator = logs().for_topic("app.logs").expect("rule");

    let mut headers = Headers::from_iter([
        header("x-actor", "ada@example.com via sso"),
        header("trace", "t-1"),
    ]);
    obfuscator.obfuscate_headers(&mut headers);

    assert_eq!(header_values(&headers), [b"*** via sso".as_slice(), b"t-1"]);
}

#[test]
fn only_a_header_rule_leaves_the_payload_filterable_on_raw_bytes() {
    let obfuscator = policy(
        "
            secret: {value: 0123456789abcdef0123456789abcdef}
            rules:
              - topics: [orders]
                headers: ['x-user-id']
            ",
    )
    .for_topic("orders")
    .expect("rule");

    assert!(!obfuscator.hides_payload());
    assert!(
        payments()
            .for_topic("payments.x")
            .expect("rule")
            .hides_payload()
    );
    assert!(
        policy(
            "
                secret: {value: 0123456789abcdef0123456789abcdef}
                rules:
                  - topics: [orders]
                    key: mask
                ",
        )
        .for_topic("orders")
        .expect("rule")
        .hides_payload()
    );
}

fn logs() -> ObfuscationPolicy {
    policy(
        r"
            secret: {value: 0123456789abcdef0123456789abcdef}
            rules:
              - topics: ['app.logs']
                patterns:
                  - regex: '\b\d{13,19}\b'
                    strategy: hash
                  - regex: '[\w.+-]+@[\w-]+\.[\w.]+'
                    strategy: mask
            ",
    )
}

#[test]
fn patterns_rewrite_every_match_in_text_a_field_rule_could_never_reach() {
    let obfuscator = logs().for_topic("app.logs").expect("rule");

    let mut value = raw("charged 4111111111111111 for ada@example.com, retry 4111111111111111");
    obfuscator.apply(Field::Value, &mut value);
    let text = value.expect("value").into_text();

    assert!(!text.contains("4111111111111111"), "{text}");
    assert!(!text.contains("ada@example.com"), "{text}");
    assert_eq!(text.matches("kx:").count(), 2, "{text}");
    assert!(text.contains("***"), "{text}");
    assert!(
        text.starts_with("charged "),
        "the rest is untouched: {text}"
    );
}

#[test]
fn a_pattern_hashes_equal_spans_to_equal_tokens() {
    let obfuscator = logs().for_topic("app.logs").expect("rule");

    let mut value = raw("pan 4111111111111111 then 4111111111111111 then 4222222222222222");
    obfuscator.apply(Field::Value, &mut value);
    let text = value.expect("value").into_text();

    let tokens: Vec<&str> = text
        .split_whitespace()
        .filter(|w| w.starts_with("kx:"))
        .collect();
    assert_eq!(tokens.len(), 3);
    assert_eq!(tokens[0], tokens[1], "the same span tokens the same way");
    assert_ne!(tokens[0], tokens[2]);
}

#[test]
fn a_pattern_that_matches_nothing_leaves_the_payload_alone() {
    let obfuscator = logs().for_topic("app.logs").expect("rule");

    let mut value = decoded(serde_json::json!({"level": "warn", "took": 12}));
    obfuscator.apply(Field::Value, &mut value);

    assert_eq!(
        value_of(&value).expect("value"),
        serde_json::json!({"level": "warn", "took": 12}),
        "an untouched record keeps its tree, and its shape"
    );
}

#[test]
fn patterns_reach_the_key_as_well_as_the_value() {
    let obfuscator = logs().for_topic("app.logs").expect("rule");

    let mut key = raw("user ada@example.com");
    obfuscator.apply(Field::Key, &mut key);

    assert_eq!(key.expect("key").into_text(), "user ***");
}

#[test]
fn a_pattern_can_delete_what_it_matches() {
    let obfuscator = policy(
        r"
            secret: {value: 0123456789abcdef0123456789abcdef}
            rules:
              - topics: ['app.logs']
                patterns:
                  - regex: 'token=\S+'
                    strategy: drop
            ",
    )
    .for_topic("app.logs")
    .expect("rule");

    let mut value = raw("GET /orders token=abc123 200");
    obfuscator.apply(Field::Value, &mut value);

    assert_eq!(value.expect("value").into_text(), "GET /orders  200");
}

#[test]
fn a_whole_field_rule_wins_over_the_patterns_beside_it() {
    let obfuscator = policy(
        r"
            secret: {value: 0123456789abcdef0123456789abcdef}
            rules:
              - topics: ['app.logs']
                value: mask
                patterns:
                  - regex: '\d+'
                    strategy: drop
            ",
    )
    .for_topic("app.logs")
    .expect("rule");

    let mut value = raw("charged 4111111111111111");
    obfuscator.apply(Field::Value, &mut value);

    assert_eq!(value.expect("value").into_text(), "***");
}

#[test]
fn topics_match_exactly_or_by_prefix_and_nothing_else() {
    let policy = policy(
        "
            secret: {value: 0123456789abcdef0123456789abcdef}
            rules:
              - topics: ['payments.*', 'audit.raw']
                value: mask
            ",
    );

    assert!(policy.for_topic("payments.authorized").is_some());
    assert!(policy.for_topic("payments.").is_some());
    assert!(policy.for_topic("audit.raw").is_some());
    assert!(policy.for_topic("audit.rawer").is_none());
    assert!(policy.for_topic("orders.created").is_none());
}

#[test]
fn the_secret_keys_the_hash_exactly_as_written() {
    let raw = "0123456789abcdef0123456789abcdef";
    let encoded =
        base64::Engine::encode(&base64::engine::general_purpose::STANDARD, raw.as_bytes());

    let token = |secret: &str| {
        let policy = policy(&format!(
            "
                secret: {{value: {secret}}}
                rules:
                  - topics: [payments]
                    value: hash
                "
        ));
        let mut value = Some(DecodedPayload::raw(Bytes::from_static(b"4111")));
        policy
            .for_topic("payments")
            .expect("rule")
            .apply(Field::Value, &mut value);
        value.expect("value").into_text()
    };

    assert_eq!(token(raw), KeyedHasher::new(raw.as_bytes()).token("4111"));
    assert_ne!(token(raw), token(&encoded));
}
