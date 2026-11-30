use super::*;
use crate::testing::{yaml, yaml_err};

fn with_secret(rules: &str) -> String {
    format!("secret: {{value: 0123456789abcdef0123456789abcdef}}\nrules:\n{rules}")
}

fn topics(rules: &str) -> Vec<String> {
    yaml::<Obfuscation>(&with_secret(rules))
        .rules
        .iter()
        .flat_map(|rule| &rule.topics)
        .map(ToString::to_string)
        .collect()
}

#[test]
fn reads_every_kind_of_rule() {
    let config: Obfuscation = yaml(&with_secret(
        "
- topics: [payments.*]
  fields:
    - {path: card.number, strategy: hash}
    - {path: card.cvv, strategy: drop}
  unparsed: allow
- topics: [audit.raw]
  key: mask
  value: hash
  headers: [x-user-id]
- topics: [app.logs]
  patterns:
    - {regex: '\\b\\d{13,19}\\b', strategy: mask}
",
    ));

    assert_eq!(
        config.secret.as_bytes(),
        b"0123456789abcdef0123456789abcdef"
    );
    let [fields, whole, patterns] = &config.rules[..] else {
        panic!("three rules: {:?}", config.rules);
    };

    assert_eq!(fields.topics, [TopicPattern::Prefix("payments.".into())]);
    assert_eq!(fields.fields[0].path, "card.number");
    assert_eq!(fields.fields[0].strategy, Strategy::Hash);
    assert_eq!(fields.fields[1].strategy, Strategy::Drop);
    assert_eq!(fields.unparsed, Unparsed::Allow);

    assert_eq!(whole.topics, [TopicPattern::Exact("audit.raw".into())]);
    assert_eq!(whole.key, Some(Strategy::Mask));
    assert_eq!(whole.value, Some(Strategy::Hash));
    assert_eq!(whole.headers, ["x-user-id"]);
    assert_eq!(whole.unparsed, Unparsed::Mask);

    assert!(patterns.patterns[0].regex.is_match("card 4111111111111111"));
    assert_eq!(patterns.patterns[0].strategy, Strategy::Mask);
}

#[test]
fn obfuscation_needs_a_long_enough_secret() {
    let missing = yaml_err::<Obfuscation>("rules: []");
    let short = yaml_err::<Obfuscation>("{secret: {value: short}, rules: []}");

    assert!(missing.contains("secret"), "{missing}");
    assert!(short.starts_with("must be at least 32 bytes"), "{short}");
}

#[test]
fn a_star_may_only_end_a_topic_pattern() {
    assert_eq!(topics("- topics: ['*']"), ["*"]);
    assert_eq!(topics("- topics: [a.b, 'c*']"), ["a.b", "c*"]);

    for pattern in ["a*b", "*a", "a**"] {
        let error = yaml_err::<Obfuscation>(&with_secret(&format!("- topics: ['{pattern}']")));
        assert!(
            error.starts_with("'*' may only end a topic pattern"),
            "{pattern}: {error}"
        );
    }
}

#[test]
fn rejects_two_patterns_that_match_one_topic() {
    for (first, second) in [
        ("orders", "orders"),
        ("orders", "ord*"),
        ("ord*", "orders"),
        ("orders.*", "ord*"),
        ("ord*", "orders.*"),
    ] {
        let error = yaml_err::<Obfuscation>(&with_secret(&format!(
            "- topics: [{first}]\n- topics: ['{second}']"
        )));
        assert!(
            error.starts_with(&format!("topics '{first}' and '{second}' overlap")),
            "{error}"
        );
    }
}

#[test]
fn accepts_patterns_that_only_look_alike() {
    assert_eq!(
        topics("- topics: [orders, orders.v2]\n- topics: ['payments.*', 'pay.*']"),
        ["orders", "orders.v2", "payments.*", "pay.*"]
    );
}

#[test]
fn rejects_a_regex_that_does_not_compile() {
    let error = yaml_err::<Obfuscation>(&with_secret(
        "- topics: [t]\n  patterns: [{regex: '(', strategy: mask}]",
    ));

    assert!(error.starts_with("regex parse error"), "{error}");
}
