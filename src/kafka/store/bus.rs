use std::collections::BTreeMap;
use std::sync::Arc;

use itertools::{EitherOrBoth, Itertools};
use tokio::sync::broadcast;

use crate::kafka::group::GroupOffset;

use super::tables::{ConfigTable, LogDirTable, SchemaIdTable, SubjectTable, Topology};

pub const BUS_CAPACITY: usize = 256;

#[derive(Debug, Clone)]
pub enum Change {
    Topology(Arc<TopologyDelta>),
    Watermarks(Arc<WatermarksTick>),
    GroupOffsets(Arc<GroupOffsetsWave>),
    Configs(Arc<ConfigsDelta>),
    Subjects(Arc<SubjectsDelta>),
    LogDirs(Arc<LogDirsDelta>),
    Acls,
    Quotas,
    ScramUsers,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TopologyDelta {
    pub added_topics: Vec<Arc<str>>,
    pub removed_topics: Vec<Arc<str>>,
    pub changed_topics: Vec<Arc<str>>,
    pub added_groups: Vec<Arc<str>>,
    pub removed_groups: Vec<Arc<str>>,
    pub changed_groups: Vec<Arc<str>>,
    pub brokers_changed: bool,
}

impl TopologyDelta {
    pub fn between(previous: Option<&Topology>, next: &Topology) -> Option<Self> {
        let empty = Topology::default();
        let previous = previous.unwrap_or(&empty);
        let (added_topics, removed_topics, changed_topics) =
            diff_maps(&previous.topics, &next.topics);
        let (added_groups, removed_groups, changed_groups) =
            diff_maps(&previous.groups, &next.groups);
        let brokers_changed =
            previous.brokers != next.brokers || previous.controller != next.controller;

        let delta = Self {
            added_topics,
            removed_topics,
            changed_topics,
            added_groups,
            removed_groups,
            changed_groups,
            brokers_changed,
        };
        (!delta.is_empty()).then_some(delta)
    }

    pub fn is_empty(&self) -> bool {
        !self.brokers_changed
            && self.added_topics.is_empty()
            && self.removed_topics.is_empty()
            && self.changed_topics.is_empty()
            && self.added_groups.is_empty()
            && self.removed_groups.is_empty()
            && self.changed_groups.is_empty()
    }

    pub fn touches_topic(&self, topic: &str) -> bool {
        self.added_topics.iter().any(|name| &**name == topic)
            || self.removed_topics.iter().any(|name| &**name == topic)
            || self.changed_topics.iter().any(|name| &**name == topic)
    }

    pub fn touches_group(&self, group: &str) -> bool {
        self.added_groups.iter().any(|id| &**id == group)
            || self.removed_groups.iter().any(|id| &**id == group)
            || self.changed_groups.iter().any(|id| &**id == group)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct WatermarksTick {
    /// Sorted by topic.
    pub rates: Vec<TopicRate>,
}

impl WatermarksTick {
    pub fn rate(&self, topic: &str) -> Option<f64> {
        let index = self
            .rates
            .binary_search_by(|rate| (*rate.topic).cmp(topic))
            .ok()?;
        Some(self.rates[index].rate)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TopicRate {
    pub topic: Arc<str>,
    pub rate: f64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupOffsetsWave {
    pub groups: Vec<GroupLagUpdate>,
}

impl GroupOffsetsWave {
    pub fn group(&self, id: &str) -> Option<&GroupLagUpdate> {
        self.groups.iter().find(|update| &*update.group == id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct GroupLagUpdate {
    pub group: Arc<str>,
    pub total_lag: i64,
    pub lag_complete: bool,
    pub offsets: Vec<GroupOffset>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigsDelta {
    pub topics: Vec<Arc<str>>,
}

impl ConfigsDelta {
    pub fn between(previous: Option<&ConfigTable>, next: &ConfigTable) -> Option<Self> {
        let mut topics: Vec<Arc<str>> = Vec::new();
        match previous {
            Some(previous) => {
                for (topic, entries) in &next.topics {
                    if previous.topics.get(topic) != Some(entries) {
                        topics.push(Arc::clone(topic));
                    }
                }
                for topic in previous.topics.keys() {
                    if !next.topics.contains_key(topic) {
                        topics.push(Arc::clone(topic));
                    }
                }
            }
            None => topics.extend(next.topics.keys().cloned()),
        }
        topics.sort();
        topics.dedup();
        (!topics.is_empty()).then_some(Self { topics })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogDirsDelta {
    /// Topics whose size moved, appeared, or disappeared.
    pub topics: Vec<Arc<str>>,
    pub brokers_changed: bool,
}

impl LogDirsDelta {
    pub fn between(previous: Option<&LogDirTable>, next: &LogDirTable) -> Option<Self> {
        let empty = LogDirTable::default();
        let previous = previous.unwrap_or(&empty);

        let mut topics: Vec<Arc<str>> = next
            .partitions
            .iter()
            .filter(|(topic, partitions)| previous.partitions.get(*topic) != Some(partitions))
            .map(|(topic, _)| Arc::clone(topic))
            .chain(
                previous
                    .partitions
                    .keys()
                    .filter(|topic| !next.partitions.contains_key(*topic))
                    .cloned(),
            )
            .collect();
        topics.sort();
        let brokers_changed = previous.brokers != next.brokers;

        (brokers_changed || !topics.is_empty()).then_some(Self {
            topics,
            brokers_changed,
        })
    }

    pub fn touches_topic(&self, topic: &str) -> bool {
        self.topics.iter().any(|name| &**name == topic)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubjectsDelta {
    pub added: Vec<Arc<str>>,
    pub removed: Vec<Arc<str>>,
    pub changed: Vec<Arc<str>>,
}

impl SubjectsDelta {
    pub fn between(previous: Option<&SubjectTable>, next: &SubjectTable) -> Option<Self> {
        Self::of(previous.map(|table| &table.subjects), &next.subjects)
    }

    pub fn of_ids(previous: Option<&SchemaIdTable>, next: &SchemaIdTable) -> Option<Self> {
        Self::of(previous.map(|table| &table.subjects), &next.subjects)
    }

    fn of<V: PartialEq>(
        previous: Option<&BTreeMap<Arc<str>, V>>,
        next: &BTreeMap<Arc<str>, V>,
    ) -> Option<Self> {
        let empty = BTreeMap::new();
        let (added, removed, changed) = diff_maps(previous.unwrap_or(&empty), next);
        (!added.is_empty() || !removed.is_empty() || !changed.is_empty()).then_some(Self {
            added,
            removed,
            changed,
        })
    }
}

#[derive(Debug)]
pub struct ChangeBus {
    sender: broadcast::Sender<Change>,
}

impl Default for ChangeBus {
    fn default() -> Self {
        Self::with_capacity(BUS_CAPACITY)
    }
}

impl ChangeBus {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_capacity(capacity: usize) -> Self {
        let (sender, _) = broadcast::channel(capacity.max(1));
        Self { sender }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Change> {
        self.sender.subscribe()
    }

    pub fn publish(&self, change: Change) {
        let _ = self.sender.send(change);
    }
}

type KeyDiff = (Vec<Arc<str>>, Vec<Arc<str>>, Vec<Arc<str>>);

fn diff_maps<V: PartialEq>(
    previous: &BTreeMap<Arc<str>, V>,
    next: &BTreeMap<Arc<str>, V>,
) -> KeyDiff {
    let mut added = Vec::new();
    let mut removed = Vec::new();
    let mut changed = Vec::new();

    for pair in previous
        .iter()
        .merge_join_by(next, |(old, _), (new, _)| old.cmp(new))
    {
        match pair {
            EitherOrBoth::Left((key, _)) => removed.push(Arc::clone(key)),
            EitherOrBoth::Right((key, _)) => added.push(Arc::clone(key)),
            EitherOrBoth::Both((key, old), (_, new)) if old != new => changed.push(Arc::clone(key)),
            EitherOrBoth::Both(..) => {}
        }
    }

    (added, removed, changed)
}

#[cfg(test)]
mod tests;
