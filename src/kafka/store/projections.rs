use std::sync::Arc;

use foldhash::{HashMap, HashMapExt};

use crate::kafka::group::{GroupMember, GroupOffset, GroupState};
use crate::kafka::metadata::Watermarks;
use crate::kafka::topic_config::{CleanupPolicy, topic_config_values};

use super::lane::LaneHealth;
use super::tables::{
    ConfigTable, GroupInfo, GroupOffsets, LogDirInfo, LogDirTable, OffsetTable, SchemaIdTable,
    SubjectInfo, SubjectTable, TopicInfo, Topology, WatermarkTable,
};

#[derive(Debug, Clone, PartialEq)]
pub struct TopicRow {
    pub name: Arc<str>,
    pub internal: bool,
    pub partition_count: i32,
    pub replication_factor: i32,
    pub retained_messages: i64,
    pub produced_total: i64,
    pub size_bytes: Option<i64>,
    pub rate: f64,
    pub retention_ms: Option<i64>,
    pub cleanup_policy: Option<CleanupPolicy>,
    pub group_count: i32,
    pub under_replicated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionRow {
    pub id: i32,
    pub leader: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    pub low_watermark: i64,
    pub high_watermark: i64,
    pub size_bytes: Option<i64>,
}

impl PartitionRow {
    pub fn under_replicated(&self) -> bool {
        self.isr.len() < self.replicas.len()
    }

    pub fn offline(&self) -> bool {
        self.leader < 0
    }

    pub fn retained(&self) -> i64 {
        (self.high_watermark - self.low_watermark).max(0)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TopicDetail {
    pub name: Arc<str>,
    pub internal: bool,
    pub partitions: Vec<PartitionRow>,
    pub replication_factor: i32,
    pub retained_messages: i64,
    pub produced_total: i64,
    pub size_bytes: Option<i64>,
    pub disk_bytes: Option<i64>,
    pub rate: f64,
    pub retention_ms: Option<i64>,
    pub cleanup_policy: Option<CleanupPolicy>,
    pub group_count: i32,
    pub under_replicated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupRow {
    pub id: Arc<str>,
    pub state: GroupState,
    pub member_count: i32,
    pub topic_names: Vec<String>,
    pub total_lag: Option<i64>,
    pub lag_complete: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupDetail {
    pub id: Arc<str>,
    pub state: GroupState,
    pub protocol: String,
    pub members: Vec<GroupMember>,
    pub offsets: Vec<GroupOffset>,
    pub total_lag: Option<i64>,
    pub lag_complete: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicGroupRow {
    pub id: Arc<str>,
    pub state: GroupState,
    pub member_count: i32,
    pub lag_on_topic: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerRow {
    pub id: i32,
    pub host: String,
    pub port: i32,
    pub rack: Option<String>,
    pub controller: bool,
    pub partition_count: i32,
    pub leader_count: i32,
    pub size_bytes: Option<i64>,
    pub log_dirs: Vec<LogDirInfo>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubjectRow {
    pub subject: Arc<str>,
    pub info: SubjectInfo,
    pub versions: Vec<SubjectVersion>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubjectVersion {
    pub version: i32,
    pub id: Option<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterHealthView {
    pub cluster: String,
    pub topology: LaneHealth,
    pub watermarks: LaneHealth,
    pub offsets: LaneHealth,
    pub configs: LaneHealth,
    pub subjects: LaneHealth,
    pub log_dirs: LaneHealth,
    pub acls: LaneHealth,
    pub quotas: LaneHealth,
    pub scram_users: LaneHealth,
    pub topic_count: i32,
    pub partition_count: i32,
    pub group_count: i32,
    pub broker_count: i32,
    pub subject_count: i32,
    pub under_replicated_partitions: i32,
    pub offline_partitions: i32,
}

fn lag_of(committed: Option<i64>, end: Option<i64>) -> Option<i64> {
    Some((end? - committed?).max(0))
}

#[derive(Debug, Clone, Copy)]
pub struct TopicLanes<'a> {
    pub topology: &'a Topology,
    pub watermarks: Option<&'a WatermarkTable>,
    pub configs: Option<&'a ConfigTable>,
    pub log_dirs: Option<&'a LogDirTable>,
}

impl TopicRow {
    pub fn project(name: &Arc<str>, topic: &TopicInfo, lanes: TopicLanes<'_>, rate: f64) -> Self {
        let (cleanup_policy, retention_ms) =
            topic_config_values(lanes.configs.and_then(|configs| configs.get(name)));

        Self {
            name: Arc::clone(name),
            internal: topic.internal,
            partition_count: topic.partitions.len() as i32,
            replication_factor: topic.replication_factor(),
            retained_messages: lanes
                .watermarks
                .map(|marks| marks.retained(name))
                .unwrap_or(0),
            produced_total: lanes
                .watermarks
                .map(|marks| marks.produced(name))
                .unwrap_or(0),
            size_bytes: lanes
                .log_dirs
                .and_then(|table| table.topic(name))
                .map(|storage| storage.size_bytes),
            rate,
            retention_ms,
            cleanup_policy,
            group_count: lanes.topology.groups_for_topic(name).len() as i32,
            under_replicated: topic.under_replicated(),
        }
    }
}

impl TopicDetail {
    pub fn project(name: &Arc<str>, topic: &TopicInfo, lanes: TopicLanes<'_>, rate: f64) -> Self {
        let partitions: Vec<PartitionRow> = topic
            .partitions
            .iter()
            .map(|partition| {
                let marks = lanes
                    .watermarks
                    .and_then(|table| table.get(name, partition.id))
                    .unwrap_or_default();
                PartitionRow {
                    id: partition.id,
                    leader: partition.leader,
                    replicas: partition.replicas.clone(),
                    isr: partition.isr.clone(),
                    low_watermark: marks.low,
                    high_watermark: marks.high,
                    size_bytes: lanes
                        .log_dirs
                        .and_then(|table| table.partition(name, partition.id))
                        .map(|storage| storage.size_bytes),
                }
            })
            .collect();
        let storage = lanes.log_dirs.and_then(|table| table.topic(name));

        let (cleanup_policy, retention_ms) =
            topic_config_values(lanes.configs.and_then(|configs| configs.get(name)));

        Self {
            name: Arc::clone(name),
            internal: topic.internal,
            replication_factor: topic.replication_factor(),
            retained_messages: partitions.iter().map(PartitionRow::retained).sum(),
            produced_total: partitions
                .iter()
                .map(|partition| partition.high_watermark.max(0))
                .sum(),
            size_bytes: storage.map(|storage| storage.size_bytes),
            disk_bytes: storage.map(|storage| storage.disk_bytes),
            rate,
            retention_ms,
            cleanup_policy,
            group_count: lanes.topology.groups_for_topic(name).len() as i32,
            under_replicated: partitions.iter().any(PartitionRow::under_replicated),
            partitions,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupLag {
    pub offsets: Vec<GroupOffset>,
    /// `None` until the offset lane has read the group's committed offsets.
    pub total: Option<i64>,
    /// Whether `total` counts every committed partition, which takes a high
    /// watermark for each.
    pub complete: bool,
}

impl GroupLag {
    pub fn project(
        group: &GroupInfo,
        offsets: Option<&GroupOffsets>,
        watermarks: Option<&WatermarkTable>,
    ) -> Self {
        let owners = group.owners();
        let mut positions: Vec<_> = positions(group, offsets, None).into_iter().collect();
        positions.sort_unstable_by_key(|(key, _)| *key);

        let rows: Vec<GroupOffset> = positions
            .into_iter()
            .map(|((topic, partition), current)| {
                let end = high_watermark(watermarks, topic, partition);
                GroupOffset {
                    topic: topic.to_owned(),
                    partition,
                    current_offset: current,
                    end_offset: end,
                    lag: lag_of(current, end),
                    member_id: owners
                        .get(&(topic, partition))
                        .map(|member| (*member).to_owned()),
                }
            })
            .collect();
        let (total, complete) = lag_totals(
            offsets.is_some(),
            rows.iter().map(|row| (row.current_offset, row.end_offset)),
        );
        Self {
            offsets: rows,
            total,
            complete,
        }
    }
}

fn positions<'a>(
    group: &'a GroupInfo,
    offsets: Option<&'a GroupOffsets>,
    topic: Option<&str>,
) -> HashMap<(&'a str, i32), Option<i64>> {
    let wanted = |name: &str| topic.is_none_or(|topic| topic == name);
    let committed = offsets
        .map(|offsets| offsets.committed.as_slice())
        .unwrap_or_default();

    let mut positions = HashMap::with_capacity(committed.len());
    for committed in committed.iter().filter(|offset| wanted(&offset.topic)) {
        positions.insert(
            (committed.topic.as_str(), committed.partition),
            Some(committed.offset),
        );
    }

    for key in group
        .assigned_partition_refs()
        .filter(|(name, _)| wanted(name))
    {
        positions.entry(key).or_insert(None);
    }
    positions
}

fn positions_lag(
    positions: &HashMap<(&str, i32), Option<i64>>,
    fetched: bool,
    watermarks: Option<&WatermarkTable>,
) -> (Option<i64>, bool) {
    lag_totals(
        fetched,
        positions.iter().map(|(&(topic, partition), &current)| {
            (current, high_watermark(watermarks, topic, partition))
        }),
    )
}

fn lag_totals(
    fetched: bool,
    positions: impl Iterator<Item = (Option<i64>, Option<i64>)>,
) -> (Option<i64>, bool) {
    let mut total = 0;
    let mut complete = true;

    for (committed, end) in positions {
        match lag_of(committed, end) {
            Some(lag) => total += lag,
            // Where the group would start on a partition it never committed
            // depends on its reset policy, so that partition has no lag to count.
            None if fetched && committed.is_none() => {}
            None => complete = false,
        }
    }

    (fetched.then_some(total), complete)
}

fn high_watermark(watermarks: Option<&WatermarkTable>, topic: &str, partition: i32) -> Option<i64> {
    watermarks
        .and_then(|table| table.get(topic, partition))
        .map(|marks: Watermarks| marks.high)
}

impl GroupRow {
    pub fn project(
        id: &Arc<str>,
        group: &GroupInfo,
        offsets: Option<&GroupOffsets>,
        watermarks: Option<&WatermarkTable>,
    ) -> Self {
        let positions = positions(group, offsets, None);
        let (total_lag, lag_complete) = positions_lag(&positions, offsets.is_some(), watermarks);
        Self {
            id: Arc::clone(id),
            state: group.state,
            member_count: group.members.len() as i32,
            topic_names: unique_topics(positions.keys().map(|(topic, _)| *topic)),
            total_lag,
            lag_complete,
        }
    }
}

impl GroupDetail {
    pub fn project(
        id: &Arc<str>,
        group: &GroupInfo,
        offsets: Option<&GroupOffsets>,
        watermarks: Option<&WatermarkTable>,
    ) -> Self {
        let lag = GroupLag::project(group, offsets, watermarks);
        Self {
            id: Arc::clone(id),
            state: group.state,
            protocol: group.protocol.clone(),
            members: group.members.clone(),
            offsets: lag.offsets,
            total_lag: lag.total,
            lag_complete: lag.complete,
        }
    }
}

impl TopicGroupRow {
    pub fn project(
        id: &Arc<str>,
        topic: &str,
        group: &GroupInfo,
        offsets: Option<&GroupOffsets>,
        watermarks: Option<&WatermarkTable>,
    ) -> Self {
        let positions = positions(group, offsets, Some(topic));
        let (lag_on_topic, _) = positions_lag(&positions, offsets.is_some(), watermarks);
        Self {
            id: Arc::clone(id),
            state: group.state,
            member_count: group.members.len() as i32,
            lag_on_topic,
        }
    }
}

impl BrokerRow {
    pub fn all(topology: &Topology, log_dirs: Option<&LogDirTable>) -> Vec<Self> {
        let mut partition_counts: HashMap<i32, i32> =
            HashMap::with_capacity(topology.brokers.len());
        let mut leader_counts: HashMap<i32, i32> = HashMap::with_capacity(topology.brokers.len());
        for partition in topology
            .topics
            .values()
            .flat_map(|topic| topic.partitions.iter())
        {
            for replica in &partition.replicas {
                *partition_counts.entry(*replica).or_default() += 1;
            }
            if !partition.offline() {
                *leader_counts.entry(partition.leader).or_default() += 1;
            }
        }

        topology
            .brokers
            .iter()
            .map(|(id, broker)| {
                let dirs = log_dirs.and_then(|table| table.broker(*id));
                Self {
                    id: *id,
                    host: broker.host.clone(),
                    port: broker.port,
                    rack: broker.rack.clone(),
                    controller: topology.controller == Some(*id),
                    partition_count: partition_counts.get(id).copied().unwrap_or(0),
                    leader_count: leader_counts.get(id).copied().unwrap_or(0),
                    size_bytes: dirs.map(|dirs| dirs.iter().map(|dir| dir.size_bytes).sum()),
                    log_dirs: dirs.map(<[LogDirInfo]>::to_vec).unwrap_or_default(),
                }
            })
            .collect()
    }
}

impl SubjectRow {
    pub fn all(subjects: &SubjectTable, ids: Option<&SchemaIdTable>) -> Vec<Self> {
        subjects
            .subjects
            .iter()
            .map(|(subject, info)| Self {
                subject: Arc::clone(subject),
                info: info.clone(),
                versions: info
                    .versions
                    .iter()
                    .map(|&version| SubjectVersion {
                        version,
                        id: if version == info.latest_version {
                            Some(info.id)
                        } else {
                            ids.and_then(|ids| ids.get(subject, version))
                        },
                    })
                    .collect(),
            })
            .collect()
    }
}

pub fn offsets_for<'a>(offsets: Option<&'a OffsetTable>, group: &str) -> Option<&'a GroupOffsets> {
    offsets?.get(group).map(Arc::as_ref)
}

fn unique_topics<'a>(names: impl Iterator<Item = &'a str>) -> Vec<String> {
    let mut topics: Vec<&str> = names.collect();
    topics.sort_unstable();
    topics.dedup();
    topics.into_iter().map(ToOwned::to_owned).collect()
}

#[cfg(test)]
mod tests;
