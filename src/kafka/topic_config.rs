use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ConfigSource {
    DynamicTopic,
    DynamicBroker,
    DynamicDefaultBroker,
    StaticBroker,
    Default,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigEntry {
    pub name: String,
    pub value: Option<String>,
    pub source: ConfigSource,
    pub read_only: bool,
    pub sensitive: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConfigEdit {
    pub set: BTreeMap<String, String>,
    pub reset: BTreeSet<String>,
}

impl ConfigEdit {
    pub fn shows_in(&self, entries: &[ConfigEntry], source: ConfigSource) -> bool {
        let entry = |name: &str| entries.iter().find(|entry| entry.name == name);
        self.set.iter().all(|(name, value)| {
            entry(name).is_some_and(|entry| {
                entry.source < source
                    || entry.source == source
                        && (entry.sensitive || entry.value.as_deref() == Some(value))
            })
        }) && self
            .reset
            .iter()
            .all(|name| entry(name).is_none_or(|entry| entry.source != source))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BrokerScope {
    Broker(i32),
    Cluster,
}

impl BrokerScope {
    pub fn source(self) -> ConfigSource {
        match self {
            Self::Broker(_) => ConfigSource::DynamicBroker,
            Self::Cluster => ConfigSource::DynamicDefaultBroker,
        }
    }
}

impl fmt::Display for BrokerScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Broker(id) => write!(f, "broker {id}"),
            Self::Cluster => f.write_str("every broker"),
        }
    }
}

impl ConfigEntry {
    pub fn lookup<'a>(entries: &'a [Self], name: &str) -> Option<&'a str> {
        entries
            .iter()
            .find(|entry| entry.name == name)
            .and_then(|entry| entry.value.as_deref())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CleanupPolicy {
    Delete,
    Compact,
    CompactDelete,
}

impl CleanupPolicy {
    pub fn parse(value: &str) -> Self {
        let mut compact = false;
        let mut delete = false;

        for part in value.split(',') {
            match part.trim() {
                "compact" => compact = true,
                "delete" => delete = true,
                _ => {}
            }
        }

        match (compact, delete) {
            (true, true) => Self::CompactDelete,
            (true, false) => Self::Compact,
            _ => Self::Delete,
        }
    }
}

pub fn topic_config_values(
    entries: Option<&[ConfigEntry]>,
) -> (Option<CleanupPolicy>, Option<i64>) {
    let entries = entries.unwrap_or(&[]);
    let cleanup_policy = ConfigEntry::lookup(entries, "cleanup.policy").map(CleanupPolicy::parse);
    let retention_ms =
        ConfigEntry::lookup(entries, "retention.ms").and_then(|value| value.parse().ok());
    (cleanup_policy, retention_ms)
}

#[cfg(test)]
mod tests;
