use std::time::Duration;

use crate::kafka::acl::AclListing;
use crate::kafka::blocking::off_runtime;
use crate::kafka::cluster::ClusterIdentity;
use crate::kafka::quota::QuotaListing;
use crate::kafka::scram::ScramListing;
use crate::kafka::topic_config::ConfigEntry;

use super::bus::ChangeBus;
use super::interest::InterestRegistry;
use super::lane::Lane;
use super::projections::{
    self, BrokerRow, ClusterHealthView, GroupDetail, GroupRow, SubjectRow, TopicDetail,
    TopicGroupRow, TopicLanes, TopicRow,
};
use super::rates::RateStore;
use super::search::{self, SearchHit};
use super::tables::{
    ConfigTable, LogDirTable, OffsetTable, SchemaIdTable, SubjectTable, Topology, WatermarkTable,
};

pub struct ClusterStore {
    pub identity: ClusterIdentity,
    pub topology: Lane<Topology>,
    pub watermarks: Lane<WatermarkTable>,
    pub offsets: Lane<OffsetTable>,
    pub configs: Lane<ConfigTable>,
    pub subjects: Lane<SubjectTable>,
    pub schema_ids: Lane<SchemaIdTable>,
    pub log_dirs: Lane<LogDirTable>,
    pub acls: Lane<AclListing>,
    pub quotas: Lane<QuotaListing>,
    pub scram_users: Lane<ScramListing>,
    pub rates: RateStore,
    pub bus: ChangeBus,
    pub interest: InterestRegistry,
}

impl std::fmt::Debug for ClusterStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterStore")
            .field("identity", &self.identity)
            .field("topology", &self.topology.version())
            .field("watermarks", &self.watermarks.version())
            .field("offsets", &self.offsets.version())
            .field("configs", &self.configs.version())
            .field("subjects", &self.subjects.version())
            .field("schema_ids", &self.schema_ids.version())
            .field("log_dirs", &self.log_dirs.version())
            .field("acls", &self.acls.version())
            .field("quotas", &self.quotas.version())
            .field("scram_users", &self.scram_users.version())
            .finish_non_exhaustive()
    }
}

impl ClusterStore {
    pub fn new(identity: ClusterIdentity, interest_ttl: Duration) -> Self {
        Self {
            identity,
            topology: Lane::new(),
            watermarks: Lane::new(),
            offsets: Lane::new(),
            configs: Lane::new(),
            subjects: Lane::new(),
            schema_ids: Lane::new(),
            log_dirs: Lane::new(),
            acls: Lane::new(),
            quotas: Lane::new(),
            scram_users: Lane::new(),
            rates: RateStore::new(),
            bus: ChangeBus::new(),
            interest: InterestRegistry::new(interest_ttl),
        }
    }

    pub fn name(&self) -> &str {
        &self.identity.name
    }

    pub fn ready(&self) -> bool {
        self.topology.ready()
    }

    /// True once the topology lane has committed or failed, so the cluster
    /// reads as up or down rather than pending.
    pub fn settled(&self) -> bool {
        self.ready() || self.topology.health().last_error.is_some()
    }

    pub async fn search(&self, term: &str) -> Vec<SearchHit> {
        let topology = self.topology.load();
        let subjects = self.subjects.load();
        let term = term.to_owned();

        off_runtime(move || search::find(topology.as_deref(), subjects.as_deref(), &term)).await
    }

    pub fn topic_rows(&self) -> Vec<TopicRow> {
        let Some(topology) = self.topology.load() else {
            return Vec::new();
        };
        let watermarks = self.watermarks.load();
        let configs = self.configs.load();
        let log_dirs = self.log_dirs.load();
        let lanes = TopicLanes {
            topology: &topology,
            watermarks: watermarks.as_deref(),
            configs: configs.as_deref(),
            log_dirs: log_dirs.as_deref(),
        };

        topology
            .topics
            .iter()
            .map(|(name, topic)| {
                TopicRow::project(name, topic, lanes, self.rates.get(name).unwrap_or(0.0))
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn topic_row(&self, name: &str) -> Option<TopicRow> {
        let topology = self.topology.load()?;
        let (key, topic) = topology.topics.get_key_value(name)?;
        let watermarks = self.watermarks.load();
        let configs = self.configs.load();
        let log_dirs = self.log_dirs.load();
        let lanes = TopicLanes {
            topology: &topology,
            watermarks: watermarks.as_deref(),
            configs: configs.as_deref(),
            log_dirs: log_dirs.as_deref(),
        };
        Some(TopicRow::project(
            key,
            topic,
            lanes,
            self.rates.get(name).unwrap_or(0.0),
        ))
    }

    pub fn topic_detail(&self, name: &str) -> Option<TopicDetail> {
        let topology = self.topology.load()?;
        let (key, topic) = topology.topics.get_key_value(name)?;
        let watermarks = self.watermarks.load();
        let configs = self.configs.load();
        let log_dirs = self.log_dirs.load();
        let lanes = TopicLanes {
            topology: &topology,
            watermarks: watermarks.as_deref(),
            configs: configs.as_deref(),
            log_dirs: log_dirs.as_deref(),
        };
        Some(TopicDetail::project(
            key,
            topic,
            lanes,
            self.rates.get(name).unwrap_or(0.0),
        ))
    }

    pub fn topic_configs(&self, name: &str) -> Option<Vec<ConfigEntry>> {
        let configs = self.configs.load()?;
        configs.get(name).map(<[ConfigEntry]>::to_vec)
    }

    pub fn group_rows(&self) -> Vec<GroupRow> {
        let Some(topology) = self.topology.load() else {
            return Vec::new();
        };
        let offsets = self.offsets.load();
        let watermarks = self.watermarks.load();

        topology
            .groups
            .iter()
            .map(|(id, group)| {
                GroupRow::project(
                    id,
                    group,
                    projections::offsets_for(offsets.as_deref(), id),
                    watermarks.as_deref(),
                )
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn group_row(&self, id: &str) -> Option<GroupRow> {
        let topology = self.topology.load()?;
        let (key, group) = topology.groups.get_key_value(id)?;
        Some(GroupRow::project(
            key,
            group,
            projections::offsets_for(self.offsets.load().as_deref(), id),
            self.watermarks.load().as_deref(),
        ))
    }

    pub fn group_detail(&self, id: &str) -> Option<GroupDetail> {
        let topology = self.topology.load()?;
        let (key, group) = topology.groups.get_key_value(id)?;
        self.interest.touch_group(key);
        Some(GroupDetail::project(
            key,
            group,
            projections::offsets_for(self.offsets.load().as_deref(), id),
            self.watermarks.load().as_deref(),
        ))
    }

    pub fn topic_groups(&self, topic: &str) -> Vec<TopicGroupRow> {
        let Some(topology) = self.topology.load() else {
            return Vec::new();
        };
        let offsets = self.offsets.load();
        let watermarks = self.watermarks.load();

        topology
            .groups_for_topic(topic)
            .iter()
            .filter_map(|id| {
                let (key, group) = topology.groups.get_key_value(id)?;
                Some(TopicGroupRow::project(
                    key,
                    topic,
                    group,
                    projections::offsets_for(offsets.as_deref(), id),
                    watermarks.as_deref(),
                ))
            })
            .collect()
    }

    pub fn broker_rows(&self) -> Vec<BrokerRow> {
        self.topology
            .load()
            .map(|topology| BrokerRow::all(&topology, self.log_dirs.load().as_deref()))
            .unwrap_or_default()
    }

    pub fn subject_rows(&self) -> Vec<SubjectRow> {
        self.subjects
            .load()
            .map(|subjects| SubjectRow::all(&subjects, self.schema_ids.load().as_deref()))
            .unwrap_or_default()
    }

    pub fn health(&self) -> ClusterHealthView {
        let topology = self.topology.load();
        let (under_replicated, offline) = topology
            .as_ref()
            .map(|topology| {
                topology
                    .topics
                    .values()
                    .flat_map(|topic| topic.partitions.iter())
                    .fold((0, 0), |(under, offline), partition| {
                        (
                            under + i32::from(partition.under_replicated()),
                            offline + i32::from(partition.offline()),
                        )
                    })
            })
            .unwrap_or((0, 0));

        ClusterHealthView {
            cluster: self.identity.name.clone(),
            topology: self.topology.health(),
            watermarks: self.watermarks.health(),
            offsets: self.offsets.health(),
            configs: self.configs.health(),
            subjects: self.subjects.health(),
            log_dirs: self.log_dirs.health(),
            acls: self.acls.health(),
            quotas: self.quotas.health(),
            scram_users: self.scram_users.health(),
            topic_count: topology
                .as_ref()
                .map(|topology| topology.topics.len() as i32)
                .unwrap_or(0),
            partition_count: topology
                .as_ref()
                .map(|topology| topology.partition_count())
                .unwrap_or(0),
            group_count: topology
                .as_ref()
                .map(|topology| topology.groups.len() as i32)
                .unwrap_or(0),
            broker_count: topology
                .as_ref()
                .map(|topology| topology.brokers.len() as i32)
                .unwrap_or(0),
            subject_count: self
                .subjects
                .load()
                .map(|subjects| subjects.subjects.len() as i32)
                .unwrap_or(0),
            under_replicated_partitions: under_replicated,
            offline_partitions: offline,
        }
    }
}

#[cfg(test)]
mod tests;
