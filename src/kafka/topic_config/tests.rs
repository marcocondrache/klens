use std::slice;

use super::*;

fn entry(name: &str, value: &str, source: ConfigSource) -> ConfigEntry {
    ConfigEntry {
        name: name.to_owned(),
        value: Some(value.to_owned()),
        source,
        read_only: false,
        sensitive: false,
    }
}

fn edit(set: &[(&str, &str)], reset: &[&str]) -> ConfigEdit {
    ConfigEdit {
        set: set
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect(),
        reset: reset.iter().map(|name| (*name).to_owned()).collect(),
    }
}

#[test]
fn a_set_shows_once_the_topic_overrides_that_value() {
    let set = edit(&[("retention.ms", "60000")], &[]);

    assert!(set.shows_in(
        &[entry("retention.ms", "60000", ConfigSource::DynamicTopic)],
        ConfigSource::DynamicTopic
    ));
    assert!(!set.shows_in(
        &[entry("retention.ms", "1", ConfigSource::DynamicTopic)],
        ConfigSource::DynamicTopic
    ));
    assert!(!set.shows_in(
        &[entry("retention.ms", "60000", ConfigSource::Default)],
        ConfigSource::DynamicTopic
    ));
    assert!(!set.shows_in(&[], ConfigSource::DynamicTopic));

    let mut hidden = entry("sasl.jaas.config", "", ConfigSource::DynamicTopic);
    hidden.value = None;
    hidden.sensitive = true;
    assert!(
        edit(&[("sasl.jaas.config", "secret")], &[])
            .shows_in(&[hidden], ConfigSource::DynamicTopic)
    );
}

#[test]
fn a_reset_shows_once_the_topic_stops_overriding() {
    let reset = edit(&[], &["cleanup.policy"]);

    assert!(reset.shows_in(
        &[entry("cleanup.policy", "delete", ConfigSource::Default)],
        ConfigSource::DynamicTopic
    ));
    assert!(reset.shows_in(&[], ConfigSource::DynamicTopic));
    assert!(!reset.shows_in(
        &[entry(
            "cleanup.policy",
            "compact",
            ConfigSource::DynamicTopic
        )],
        ConfigSource::DynamicTopic
    ));
}

#[test]
fn an_edit_shows_only_when_every_change_does() {
    let both = edit(&[("retention.ms", "60000")], &["cleanup.policy"]);
    let set = entry("retention.ms", "60000", ConfigSource::DynamicTopic);
    let kept = entry("cleanup.policy", "compact", ConfigSource::DynamicTopic);

    assert!(both.shows_in(slice::from_ref(&set), ConfigSource::DynamicTopic));
    assert!(!both.shows_in(&[set, kept.clone()], ConfigSource::DynamicTopic));
    assert!(!both.shows_in(&[kept], ConfigSource::DynamicTopic));
}

#[test]
fn a_value_from_a_winning_source_hides_a_change_beneath_it() {
    let set = edit(&[("log.retention.ms", "60000")], &[]);
    let reset = edit(&[], &["log.retention.ms"]);
    let own = entry("log.retention.ms", "1", ConfigSource::DynamicBroker);
    let shared = entry(
        "log.retention.ms",
        "60000",
        ConfigSource::DynamicDefaultBroker,
    );
    let fixed = entry("log.retention.ms", "60000", ConfigSource::StaticBroker);

    assert!(set.shows_in(slice::from_ref(&shared), ConfigSource::DynamicDefaultBroker));
    assert!(set.shows_in(slice::from_ref(&own), ConfigSource::DynamicDefaultBroker));
    assert!(!set.shows_in(slice::from_ref(&fixed), ConfigSource::DynamicDefaultBroker));
    assert!(!set.shows_in(slice::from_ref(&shared), ConfigSource::DynamicBroker));

    assert!(reset.shows_in(&[own], ConfigSource::DynamicDefaultBroker));
    assert!(reset.shows_in(&[fixed], ConfigSource::DynamicDefaultBroker));
    assert!(!reset.shows_in(&[shared], ConfigSource::DynamicDefaultBroker));
}

#[test]
fn a_broker_scope_reads_back_at_its_own_source() {
    assert_eq!(BrokerScope::Broker(1).source(), ConfigSource::DynamicBroker);
    assert_eq!(
        BrokerScope::Cluster.source(),
        ConfigSource::DynamicDefaultBroker
    );
    assert_eq!(BrokerScope::Broker(1).to_string(), "broker 1");
    assert_eq!(BrokerScope::Cluster.to_string(), "every broker");
}

#[test]
fn cleanup_policy_parses_combined_values() {
    assert_eq!(
        CleanupPolicy::parse("compact,delete"),
        CleanupPolicy::CompactDelete
    );
    assert_eq!(CleanupPolicy::parse("compact"), CleanupPolicy::Compact);
    assert_eq!(CleanupPolicy::parse("delete"), CleanupPolicy::Delete);
}

#[test]
fn topic_config_values_are_unknown_until_the_topic_reports_them() {
    assert_eq!(
        topic_config_values(None),
        (None, None),
        "no config reported"
    );

    let entries = [ConfigEntry {
        name: "retention.ms".into(),
        value: Some("604800000".into()),
        source: ConfigSource::DynamicTopic,
        read_only: false,
        sensitive: false,
    }];
    assert_eq!(
        topic_config_values(Some(&entries)),
        (None, Some(604_800_000))
    );
}
