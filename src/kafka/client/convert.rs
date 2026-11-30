use std::collections::HashMap;

use bytes::Bytes;
use krafka::TopicInfo;
use krafka::admin::{
    ConfigEntry as KrafkaConfigEntry, ConfigOp, ConfigResource, ConsumerGroupDescription,
    ConsumerGroupMember, GroupOffset, LogDirDescription, TopicPartition, TopicPartitionAssignment,
};
use krafka::consumer::FetchMetadataResult;
use krafka::error::{ErrorCode, KrafkaError};
use krafka::producer::Record;
use tracing::warn;

use crate::kafka::error::{KafkaError, Refusal};
use crate::kafka::group::{
    CommittedOffset, GroupMember, GroupSnapshot, GroupState, MemberAssignment,
};
use crate::kafka::metadata::{
    BrokerMetadata, MetadataSnapshot, NewTopic, PartitionMetadata, RecordDeletion, TopicMetadata,
    is_internal_topic, validate_topic_name,
};
use crate::kafka::produce::NewRecord;
use crate::kafka::storage::{LogDir, ReplicaLog};
use crate::kafka::topic_config::{BrokerScope, ConfigEdit, ConfigEntry, ConfigSource};

impl MetadataSnapshot {
    pub(super) fn from_krafka(cached: FetchMetadataResult) -> Self {
        Self {
            brokers: cached
                .brokers
                .into_iter()
                .map(|broker| BrokerMetadata {
                    id: broker.id(),
                    host: broker.host().to_owned(),
                    port: broker.port(),
                    rack: broker.rack().map(str::to_owned),
                })
                .collect(),
            topics: cached
                .topics
                .into_iter()
                .map(TopicMetadata::from_krafka)
                .collect(),
        }
    }
}

pub(super) fn refused<T>(result: Result<T, KrafkaError>) -> Result<T, KafkaError> {
    result.map_err(|error| match error {
        KrafkaError::Broker { code, message } => KafkaError::Refused(Refusal {
            code,
            reason: Some(message),
        }),
        error => error.into(),
    })
}

/// `None` when the broker will not let klens describe the cluster at all.
pub(super) fn unless_denied<T>(result: Result<T, KrafkaError>) -> Result<Option<T>, KafkaError> {
    match result {
        Ok(described) => Ok(Some(described)),
        Err(KrafkaError::Broker {
            code: ErrorCode::ClusterAuthorizationFailed,
            ..
        }) => Ok(None),
        Err(KrafkaError::Broker { message, .. }) => Err(KafkaError::Admin(message)),
        Err(error) => Err(error.into()),
    }
}

const HIGH_WATERMARK: i64 = -1;

impl RecordDeletion {
    pub(super) fn to_krafka(&self) -> impl Iterator<Item = (TopicPartition, i64)> + '_ {
        self.before.iter().map(|(&partition, before)| {
            (
                TopicPartition::new(self.topic.as_str(), partition),
                before.unwrap_or(HIGH_WATERMARK),
            )
        })
    }
}

/// krafka's message for a failed produce names the partition, not Kafka's
/// reason, so only the code is kept.
pub(super) fn produce_refusal(error: KrafkaError) -> KafkaError {
    match error {
        KrafkaError::Broker { code, .. } if !code.is_retriable() => {
            KafkaError::Refused(Refusal { code, reason: None })
        }
        error => error.into(),
    }
}

impl NewRecord {
    pub(super) fn to_krafka(&self) -> Record {
        let mut record = Record::new(self.topic.as_str(), Bytes::new());
        record.partition = self.partition;
        record.key = self.key.clone();
        record.value = self.value.clone();
        record.headers = self
            .headers
            .iter()
            .map(|header| (header.key.clone(), Some(Bytes::from(header.value.clone()))))
            .collect();
        record
    }
}

impl ConfigEdit {
    pub(super) fn to_krafka(&self) -> Vec<ConfigOp> {
        let set = self
            .set
            .iter()
            .map(|(name, value)| ConfigOp::set(name, value));
        let reset = self.reset.iter().map(ConfigOp::delete);
        set.chain(reset).collect()
    }
}

const BROKER_DEFAULT: i16 = -1;

impl NewTopic {
    pub(super) fn to_krafka(&self) -> Result<krafka::admin::NewTopic, KafkaError> {
        let topic = krafka::admin::NewTopic::new(
            &self.name,
            self.partitions
                .map_or(BROKER_DEFAULT.into(), |count| count.get().into()),
            self.replication_factor
                .map_or(BROKER_DEFAULT, |factor| factor.get().into()),
        )?;
        Ok(self
            .configs
            .iter()
            .fold(topic, |topic, (name, value)| topic.with_config(name, value)))
    }
}

impl TopicMetadata {
    pub(super) fn from_krafka(topic: TopicInfo) -> Self {
        let mut partitions: Vec<PartitionMetadata> = topic
            .partitions
            .into_values()
            .map(|partition| PartitionMetadata {
                id: partition.partition,
                leader: partition.leader,
                replicas: partition.replicas,
                isr: partition.isr,
            })
            .collect();
        partitions.sort_unstable_by_key(|partition| partition.id);

        Self {
            internal: topic.is_internal || is_internal_topic(&topic.name),
            name: topic.name,
            partitions,
        }
    }
}

impl GroupSnapshot {
    pub(super) fn from_krafka(description: ConsumerGroupDescription) -> Self {
        let mut members: Vec<GroupMember> = description
            .members
            .into_iter()
            .map(GroupMember::from_krafka)
            .collect();
        members.shrink_to_fit();

        Self {
            id: description.group_id,
            state: GroupState::parse(&description.state),
            protocol: description.assignor.unwrap_or_default(),
            members,
            committed: Vec::new(),
        }
    }
}

impl GroupMember {
    fn from_krafka(member: ConsumerGroupMember) -> Self {
        Self {
            id: member.member_id,
            client_id: member.client_id,
            host: member.client_host.trim_start_matches('/').to_owned(),
            assignments: member
                .assignment
                .map(|assigned| {
                    let mut assignments: Vec<MemberAssignment> = assigned
                        .into_iter()
                        .filter_map(MemberAssignment::from_krafka)
                        .collect();
                    assignments.shrink_to_fit();
                    assignments
                })
                .unwrap_or_default(),
        }
    }
}

impl MemberAssignment {
    fn from_krafka(assignment: TopicPartitionAssignment) -> Option<Self> {
        (!assignment.topic_name.is_empty()).then_some(Self {
            topic: assignment.topic_name,
            partitions: assignment.partitions,
        })
    }
}

pub(super) fn committed_from_krafka(
    group: &str,
    offsets: HashMap<TopicPartition, Result<GroupOffset, KrafkaError>>,
) -> Vec<CommittedOffset> {
    let mut committed: Vec<CommittedOffset> = offsets
        .into_iter()
        .filter_map(|(partition, offset)| match offset {
            Ok(offset) => CommittedOffset::from_krafka(partition, offset.offset),
            Err(error) => {
                warn!(
                    group,
                    topic = partition.topic,
                    partition = partition.partition,
                    %error,
                    "skipping a committed offset Kafka would not return"
                );
                None
            }
        })
        .collect();
    committed.shrink_to_fit();
    committed
}

impl CommittedOffset {
    fn from_krafka(partition: TopicPartition, offset: Option<i64>) -> Option<Self> {
        let offset = offset?;
        validate_topic_name(&partition.topic).ok()?;
        Some(Self {
            topic: partition.topic,
            partition: partition.partition,
            offset,
        })
    }
}

impl LogDir {
    pub(super) fn from_krafka(
        broker: i32,
        path: String,
        dir: Result<LogDirDescription, KrafkaError>,
    ) -> Self {
        let dir = match dir {
            Ok(dir) => dir,
            Err(error) => {
                return Self {
                    broker,
                    path,
                    error: Some(error.to_string()),
                    total_bytes: None,
                    usable_bytes: None,
                    cordoned: false,
                    replicas: Vec::new(),
                };
            }
        };

        Self {
            broker,
            path,
            error: None,
            total_bytes: dir.total_bytes,
            usable_bytes: dir.usable_bytes,
            cordoned: dir.is_cordoned,
            replicas: dir
                .replicas
                .into_iter()
                .map(|(partition, replica)| ReplicaLog {
                    topic: partition.topic,
                    partition: partition.partition,
                    size_bytes: replica.size,
                    future: replica.is_future,
                })
                .collect(),
        }
    }
}

impl From<KrafkaConfigEntry> for ConfigEntry {
    fn from(entry: KrafkaConfigEntry) -> Self {
        Self {
            name: entry.name,
            value: entry.value,
            source: ConfigSource::from_krafka(entry.config_source),
            read_only: entry.read_only,
            sensitive: entry.is_sensitive,
        }
    }
}

impl BrokerScope {
    pub(super) fn to_krafka(self) -> ConfigResource {
        match self {
            Self::Broker(id) => ConfigResource::broker(id),
            Self::Cluster => ConfigResource::broker_default(),
        }
    }
}

impl ConfigSource {
    fn from_krafka(source: i8) -> Self {
        match source {
            1 => Self::DynamicTopic,
            2 => Self::DynamicBroker,
            3 => Self::DynamicDefaultBroker,
            4 => Self::StaticBroker,
            _ => Self::Default,
        }
    }
}

#[cfg(test)]
mod tests;
