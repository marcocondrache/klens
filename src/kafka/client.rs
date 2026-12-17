mod convert;
mod groups;
mod offsets;
mod pool;
mod scan;
mod tail;
#[cfg(test)]
pub(crate) mod testing;
mod transport;

use std::collections::BTreeMap;
use std::num::NonZeroU16;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use foldhash::{HashMap, HashMapExt};
use krafka::admin::{
    AclFilter, AlterClientQuotasOptions, AlterConsumerGroupOffsetsOptions,
    AlterUserScramCredentialsOptions, ClientQuotaAlteration, ClientQuotaFilter, ConfigResource,
    ConsumerGroupListing, CreateAclsOptions, CreatePartitionsOptions, CreateTopicsOptions,
    DeleteAclsOptions, DeleteConsumerGroupOffsetsOptions, DeleteConsumerGroupsOptions,
    DeleteRecordsOptions, DeleteTopicsOptions, DescribeAclsOptions, DescribeClientQuotasOptions,
    DescribeConfigsOptions, DescribeConsumerGroupsOptions, DescribeLogDirsOptions,
    DescribeUserScramCredentialsOptions, IncrementalAlterConfigsOptions,
    ListConsumerGroupOffsetsOptions, ListConsumerGroupsOptions, ListOffsetsOptions,
    ListTopicsOptions, ListedOffset, OffsetSpec, ScramCredentialDeletion, TopicPartition,
};
use krafka::error::KrafkaError;
use krafka::producer::Producer;
use tokio::sync::OnceCell;

use crate::config::{self, ScanTuning, Tuning};
use crate::kafka::acl::{Acl, AclListing};
use crate::kafka::cluster::ClusterIdentity;
use crate::kafka::error::KafkaError;
use crate::kafka::group::{CommittedOffset, GroupSnapshot};
use crate::kafka::metadata::{MetadataSnapshot, NewTopic, TopicMetadata, validate_topic_name};
use crate::kafka::model::{
    NewRecord, PartitionWindow, ProducedRecord, RecordDeletion, ScanConsumer, TailConsumer,
    TailPosition,
};
use crate::kafka::quota::{ClientQuota, DescribedQuota, QuotaListing};
use crate::kafka::registry::client::SchemaRegistryClient;
use crate::kafka::registry::decode::PayloadDecoder;
use crate::kafka::registry::{
    KnownSchemas, NewSchema, RegisteredSchema, RegisteredVersion, SchemaCompatibility,
    SchemaDeletion, SchemaSubject,
};
use crate::kafka::scan::obfuscate::ObfuscationPolicy;
use crate::kafka::scan::payload::PayloadCodec;
use crate::kafka::scram::{DescribedUser, NewScramCredential, ScramListing, ScramMechanism};
use crate::kafka::session::{ClusterSession, OffsetLookup};
use crate::kafka::storage::LogDir;
use crate::kafka::topic_config::{BrokerScope, ConfigEdit, ConfigEntry};

use convert::{committed_from_krafka, produce_refusal, refused, unless_denied};
use groups::{LISTED_GROUP_TYPES, ListedGroup, snapshots_from_descriptions, split_empty_groups};
use offsets::{log_offsets, time_offsets};
use pool::ScanPool;
use scan::ReaderConfig;
use tail::TailLease;
use transport::{Connector, Transport};

pub struct KafkaClient {
    identity: ClusterIdentity,
    consume_timeout: Duration,
    scan_poll_wait: Duration,
    scan_tuning: ScanTuning,
    scan_reader: ReaderConfig,
    tail_reader: ReaderConfig,
    connector: Connector,
    link: OnceCell<Link>,
    producer: OnceCell<Producer>,
    schema_registry: Option<Arc<PayloadDecoder>>,
    obfuscation: Option<Arc<ObfuscationPolicy>>,
}

/// The clients klens holds once a bootstrap server has answered.
struct Link {
    transport: Transport,
    scans: Arc<ScanPool>,
}

impl Link {
    async fn open(
        connector: &Connector,
        scan_tuning: &ScanTuning,
        scan_reader: ReaderConfig,
    ) -> Result<Self, KafkaError> {
        let transport = Transport::connect(connector).await?;
        let scan_client = connector.connect().await?;

        Ok(Self {
            transport,
            scans: ScanPool::spawn(scan_client, scan_tuning, scan_reader),
        })
    }
}

impl std::fmt::Debug for KafkaClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaClient")
            .field("identity", &self.identity)
            .finish_non_exhaustive()
    }
}

impl KafkaClient {
    /// Reaches no broker. The client connects on first use.
    pub fn new(name: &str, cluster: &config::Cluster, tuning: &Tuning) -> Result<Self, KafkaError> {
        let identity = ClusterIdentity::new(name);
        let schema_registry = cluster
            .schema_registry
            .as_ref()
            .map(|registry| {
                SchemaRegistryClient::new(identity.name.clone(), registry, &tuning.schema_registry)
                    .map(|client| {
                        Arc::new(PayloadDecoder::new(
                            client,
                            tuning.schema_registry.missing_schema_ttl,
                        ))
                    })
            })
            .transpose()?;

        let obfuscation = cluster
            .obfuscation
            .as_ref()
            .map(|rules| Arc::new(ObfuscationPolicy::compile(rules)));

        Ok(Self {
            identity,
            consume_timeout: tuning.kafka.consume_timeout,
            scan_poll_wait: tuning.scan.poll_wait,
            scan_tuning: tuning.scan,
            scan_reader: ReaderConfig::for_scans(tuning),
            tail_reader: ReaderConfig::new(tuning, tuning.tail.poll_wait),
            connector: Connector::new(name, cluster, &tuning.kafka),
            link: OnceCell::new(),
            producer: OnceCell::new(),
            schema_registry,
            obfuscation,
        })
    }

    /// A failed attempt leaves the cell empty, so the next call tries again
    /// and a cluster that was down when klens started is read once it answers.
    async fn link(&self) -> Result<&Link, KafkaError> {
        self.link
            .get_or_try_init(|| Link::open(&self.connector, &self.scan_tuning, self.scan_reader))
            .await
    }

    async fn transport(&self) -> Result<&Transport, KafkaError> {
        Ok(&self.link().await?.transport)
    }

    async fn list_offsets(
        &self,
        topics: &HashMap<String, Vec<i32>>,
        spec: OffsetSpec,
    ) -> Result<OffsetLookup, KafkaError> {
        let specs = offset_specs(topics, spec);
        if specs.is_empty() {
            return Ok(OffsetLookup::default());
        }

        let listed = self
            .transport()
            .await?
            .admin
            .list_offsets(specs, ListOffsetsOptions::default())
            .await?;
        Ok(log_offsets(listed.into_iter().map(listed_offset_parts)))
    }
}

#[async_trait]
impl ClusterSession for KafkaClient {
    fn identity(&self) -> &ClusterIdentity {
        &self.identity
    }

    fn consume_timeout(&self) -> Duration {
        self.consume_timeout
    }

    fn scan_poll_wait(&self) -> Duration {
        self.scan_poll_wait
    }

    async fn metadata(&self) -> Result<MetadataSnapshot, KafkaError> {
        let transport = self.transport().await?;

        // Listing the topics refreshes the metadata cache the clients share.
        transport
            .admin
            .list_topics(ListTopicsOptions::default().include_internal(true))
            .await?;
        let cached = transport.metadata.fetch_metadata(None).await?;
        Ok(MetadataSnapshot::from_krafka(cached))
    }

    async fn topic_metadata(&self, topic: &str) -> Result<TopicMetadata, KafkaError> {
        let unknown = || KafkaError::UnknownTopic {
            cluster: self.identity.name.clone(),
            topic: topic.to_owned(),
        };
        if validate_topic_name(topic).is_err() {
            return Err(unknown());
        }

        self.transport()
            .await?
            .metadata
            .fetch_metadata(Some(topic))
            .await?
            .topics
            .into_iter()
            .next()
            .map(TopicMetadata::from_krafka)
            .ok_or_else(unknown)
    }

    async fn groups(&self) -> Result<Vec<GroupSnapshot>, KafkaError> {
        let admin = &self.transport().await?.admin;
        let listing = ListConsumerGroupsOptions::default().types(owned(&LISTED_GROUP_TYPES));
        let listed = admin.list_consumer_groups(listing).await?;
        let (active, mut groups) = split_empty_groups(listed_groups(listed)?);
        groups.extend(snapshots_from_descriptions(
            admin
                .describe_consumer_groups(active, DescribeConsumerGroupsOptions::default())
                .await?,
        ));
        Ok(groups)
    }

    async fn committed_offsets(
        &self,
        group_id: &str,
        partitions: Option<&[(&str, i32)]>,
    ) -> Result<Vec<CommittedOffset>, KafkaError> {
        let mut options = ListConsumerGroupOffsetsOptions::default();
        if let Some(partitions) = partitions {
            let partitions: Vec<TopicPartition> = partitions
                .iter()
                .filter(|(topic, _)| validate_topic_name(topic).is_ok())
                .map(|&(topic, partition)| TopicPartition::new(topic, partition))
                .collect();
            if partitions.is_empty() {
                return Ok(Vec::new());
            }
            options = options.partitions(partitions);
        }

        let listed = self
            .transport()
            .await?
            .admin
            .list_consumer_group_offsets(group_id, options)
            .await?;
        Ok(committed_from_krafka(group_id, listed))
    }

    async fn low_watermarks(
        &self,
        topics: &HashMap<String, Vec<i32>>,
    ) -> Result<OffsetLookup, KafkaError> {
        self.list_offsets(topics, OffsetSpec::Earliest).await
    }

    async fn high_watermarks(
        &self,
        topics: &HashMap<String, Vec<i32>>,
    ) -> Result<OffsetLookup, KafkaError> {
        self.list_offsets(topics, OffsetSpec::Latest).await
    }

    async fn offsets_for_times(
        &self,
        topic: &str,
        partitions: &[i32],
        timestamp: i64,
    ) -> Result<HashMap<i32, Option<i64>>, KafkaError> {
        if partitions.is_empty() || validate_topic_name(topic).is_err() {
            return Ok(HashMap::new());
        }

        let specs = partitions.iter().map(|&partition| {
            (
                TopicPartition::new(topic, partition),
                OffsetSpec::Timestamp(timestamp),
            )
        });
        let listed = self
            .transport()
            .await?
            .admin
            .list_offsets(specs, ListOffsetsOptions::default())
            .await?;
        time_offsets(listed.into_iter().map(listed_offset_parts))
    }

    async fn topic_configs(
        &self,
        topics: &[&str],
    ) -> Result<HashMap<String, Vec<ConfigEntry>>, KafkaError> {
        if topics.is_empty() {
            return Ok(HashMap::new());
        }

        let described = self
            .transport()
            .await?
            .admin
            .describe_configs(
                topics.iter().map(|topic| ConfigResource::topic(*topic)),
                DescribeConfigsOptions::default(),
            )
            .await?;

        described
            .into_iter()
            .filter_map(|(resource, configs)| match configs {
                Ok(configs) => Some(Ok((
                    resource.name,
                    configs.into_iter().map(ConfigEntry::from).collect(),
                ))),
                // A broker that refuses one topic, such as for a missing
                // DescribeConfigs ACL, leaves that topic unknown rather than
                // failing every other topic's configs.
                Err(KrafkaError::Broker { .. }) => None,
                Err(error) => Some(Err(error.into())),
            })
            .collect()
    }

    async fn broker_configs(&self, broker_id: i32) -> Result<Vec<ConfigEntry>, KafkaError> {
        let described = self
            .transport()
            .await?
            .admin
            .describe_configs(
                [ConfigResource::broker(broker_id)],
                DescribeConfigsOptions::default(),
            )
            .await?;

        match described.into_values().next() {
            Some(Ok(configs)) => Ok(configs.into_iter().map(ConfigEntry::from).collect()),
            Some(Err(KrafkaError::Broker { message, .. })) => Err(KafkaError::BrokerConfigs {
                id: broker_id,
                message,
            }),
            Some(Err(error)) => Err(error.into()),
            None => Ok(Vec::new()),
        }
    }

    async fn log_dirs(&self) -> Result<Vec<LogDir>, KafkaError> {
        let transport = self.transport().await?;
        let cached = transport.metadata.fetch_metadata(None).await?;
        let brokers = cached.brokers.iter().map(|broker| broker.id());
        let described = transport
            .admin
            .describe_log_dirs(brokers, DescribeLogDirsOptions::default())
            .await?;

        let mut dirs = Vec::new();
        for (broker, broker_dirs) in described {
            dirs.extend(
                broker_dirs?
                    .into_iter()
                    .map(|(path, dir)| LogDir::from_krafka(broker, path, dir)),
            );
        }
        Ok(dirs)
    }

    async fn open_scan(
        &self,
        topic: &str,
        windows: &[PartitionWindow],
    ) -> Result<Box<dyn ScanConsumer>, KafkaError> {
        Ok(Box::new(
            self.link().await?.scans.acquire(topic, windows).await?,
        ))
    }

    async fn open_tail(
        &self,
        topic: &str,
        start: &[TailPosition],
    ) -> Result<Box<dyn TailConsumer>, KafkaError> {
        Ok(Box::new(
            TailLease::open(&self.connector, topic, start, self.tail_reader).await?,
        ))
    }

    fn payload_codec(&self) -> Option<Arc<dyn PayloadCodec>> {
        self.schema_registry
            .clone()
            .map(|decoder| decoder as Arc<dyn PayloadCodec>)
    }

    fn obfuscation(&self) -> Option<Arc<ObfuscationPolicy>> {
        self.obfuscation.clone()
    }

    fn has_schema_registry(&self) -> bool {
        self.schema_registry.is_some()
    }

    async fn schema_subjects(
        &self,
        known: &dyn KnownSchemas,
    ) -> Result<Vec<SchemaSubject>, KafkaError> {
        let Some(decoder) = &self.schema_registry else {
            return Ok(Vec::new());
        };
        decoder.client().subjects(known).await
    }

    async fn subject_schema(
        &self,
        subject: &str,
        version: i32,
    ) -> Result<RegisteredSchema, KafkaError> {
        let Some(decoder) = &self.schema_registry else {
            return Err(KafkaError::UnknownSubject {
                cluster: self.identity.name.clone(),
                subject: subject.to_owned(),
                version,
            });
        };
        decoder
            .client()
            .schema_by_subject_version(subject, version)
            .await
    }

    async fn schema_version_ids(
        &self,
        versions: &[(Arc<str>, i32)],
    ) -> Result<Vec<(Arc<str>, RegisteredVersion)>, KafkaError> {
        let Some(decoder) = &self.schema_registry else {
            return Ok(Vec::new());
        };
        Ok(decoder.client().version_ids(versions).await)
    }

    async fn acls(&self) -> Result<AclListing, KafkaError> {
        AclListing::from_admin_result(
            &self.identity.name,
            self.transport()
                .await?
                .admin
                .describe_acls(AclFilter::all(), DescribeAclsOptions::default())
                .await,
        )
    }

    async fn client_quotas(&self) -> Result<QuotaListing, KafkaError> {
        let described = self
            .transport()
            .await?
            .admin
            .describe_client_quotas(
                ClientQuotaFilter::all(),
                DescribeClientQuotasOptions::default(),
            )
            .await;
        let Some(described) = unless_denied(described)? else {
            return Ok(QuotaListing::Denied);
        };

        Ok(QuotaListing::from_describe(
            &self.identity.name,
            described
                .into_iter()
                .map(|(entity, values)| DescribedQuota {
                    entity: entity.0.into_iter().collect(),
                    values: values.into_iter().collect(),
                }),
        ))
    }

    async fn scram_users(&self) -> Result<ScramListing, KafkaError> {
        let described = self
            .transport()
            .await?
            .admin
            .describe_user_scram_credentials(None, DescribeUserScramCredentialsOptions::default())
            .await;
        let Some(described) = unless_denied(described)? else {
            return Ok(ScramListing::Denied);
        };

        let mut users = Vec::with_capacity(described.len());
        for (name, infos) in described {
            users.push(DescribedUser {
                name,
                credentials: infos?
                    .into_iter()
                    .map(|info| (info.mechanism, info.iterations))
                    .collect(),
            });
        }
        Ok(ScramListing::from_describe(users))
    }

    async fn create_topic(&self, topic: &NewTopic) -> Result<(), KafkaError> {
        self.transport()
            .await?
            .admin
            .create_topics([topic.to_krafka()?], CreateTopicsOptions::default())
            .await?
            .into_values()
            .try_for_each(|created| refused(created).map(drop))
    }

    async fn delete_topic(&self, topic: &str) -> Result<(), KafkaError> {
        self.transport()
            .await?
            .admin
            .delete_topics([topic], DeleteTopicsOptions::default())
            .await?
            .into_values()
            .try_for_each(refused)
    }

    async fn alter_topic_configs(&self, topic: &str, edit: &ConfigEdit) -> Result<(), KafkaError> {
        self.alter_configs(ConfigResource::topic(topic), edit).await
    }

    async fn alter_broker_configs(
        &self,
        scope: BrokerScope,
        edit: &ConfigEdit,
    ) -> Result<(), KafkaError> {
        self.alter_configs(scope.to_krafka(), edit).await
    }

    async fn add_partitions(&self, topic: &str, total: NonZeroU16) -> Result<(), KafkaError> {
        self.transport()
            .await?
            .admin
            .create_partitions(
                [(topic, i32::from(total.get()))],
                CreatePartitionsOptions::default(),
            )
            .await?
            .into_values()
            .try_for_each(refused)
    }

    async fn delete_records(
        &self,
        deletion: &RecordDeletion,
    ) -> Result<BTreeMap<i32, i64>, KafkaError> {
        self.transport()
            .await?
            .admin
            .delete_records(deletion.to_krafka(), DeleteRecordsOptions::default())
            .await?
            .into_iter()
            .map(|(partition, low_watermark)| Ok((partition.partition, refused(low_watermark)?)))
            .collect()
    }

    async fn encode_payload(&self, schema_id: i32, json: &str) -> Result<Bytes, KafkaError> {
        self.registry()?.encode(schema_id, json).await
    }

    async fn produce(&self, record: &NewRecord) -> Result<ProducedRecord, KafkaError> {
        let transport = self.transport().await?;
        let producer = self
            .producer
            .get_or_try_init(|| transport.producer())
            .await?;
        let sent = producer
            .send(record.to_krafka())
            .await
            .map_err(produce_refusal)?;
        Ok(ProducedRecord {
            partition: sent.partition,
            offset: sent.offset,
        })
    }

    async fn alter_group_offsets(
        &self,
        group: &str,
        offsets: &[CommittedOffset],
    ) -> Result<(), KafkaError> {
        let offsets = offsets.iter().map(|offset| {
            (
                TopicPartition::new(offset.topic.as_str(), offset.partition),
                offset.offset,
            )
        });
        self.transport()
            .await?
            .admin
            .alter_consumer_group_offsets(
                group,
                offsets,
                AlterConsumerGroupOffsetsOptions::default(),
            )
            .await?
            .into_values()
            .try_for_each(refused)
    }

    async fn delete_group(&self, group: &str) -> Result<(), KafkaError> {
        self.transport()
            .await?
            .admin
            .delete_consumer_groups([group], DeleteConsumerGroupsOptions::default())
            .await?
            .into_values()
            .try_for_each(refused)
    }

    async fn delete_group_offsets(
        &self,
        group: &str,
        topic: &str,
        partitions: &[i32],
    ) -> Result<(), KafkaError> {
        let partitions = partitions
            .iter()
            .map(|&partition| TopicPartition::new(topic, partition));
        self.transport()
            .await?
            .admin
            .delete_consumer_group_offsets(
                group,
                partitions,
                DeleteConsumerGroupOffsetsOptions::default(),
            )
            .await?
            .into_values()
            .try_for_each(refused)
    }

    async fn register_schema(&self, schema: &NewSchema) -> Result<RegisteredVersion, KafkaError> {
        self.registry()?.register(schema).await
    }

    async fn delete_schema(&self, deletion: &SchemaDeletion) -> Result<(), KafkaError> {
        self.registry()?.delete(deletion).await
    }

    async fn set_compatibility(
        &self,
        subject: &str,
        level: SchemaCompatibility,
    ) -> Result<(), KafkaError> {
        self.registry()?.set_compatibility(subject, level).await
    }

    async fn create_acls(&self, acls: &[Acl]) -> Result<(), KafkaError> {
        let bindings = acls.iter().map(Acl::to_krafka).collect();
        self.transport()
            .await?
            .admin
            .create_acls(bindings, CreateAclsOptions::default())
            .await?
            .into_iter()
            .try_for_each(|(_, created)| refused(created))
    }

    async fn delete_acl(&self, acl: &Acl) -> Result<(), KafkaError> {
        let deleted = self
            .transport()
            .await?
            .admin
            .delete_acls(vec![acl.to_krafka_filter()], DeleteAclsOptions::default())
            .await?;
        for (_, deleted) in deleted {
            if let Some((_, error)) = refused(deleted)?.failed.into_iter().next() {
                return refused(Err(error));
            }
        }
        Ok(())
    }

    async fn alter_client_quota(&self, quota: &ClientQuota) -> Result<(), KafkaError> {
        let alteration = ClientQuotaAlteration::new(
            quota
                .entity
                .iter()
                .map(|part| (part.entity_type.wire(), part.name.as_deref()))
                .collect(),
            quota
                .values
                .entries()
                .into_iter()
                .map(|(key, value)| (key.to_owned(), value))
                .collect(),
        );
        self.transport()
            .await?
            .admin
            .alter_client_quotas(vec![alteration], AlterClientQuotasOptions::default())
            .await?
            .into_values()
            .try_for_each(refused)
    }

    async fn set_scram_credential(
        &self,
        credential: &NewScramCredential,
    ) -> Result<(), KafkaError> {
        let credential = credential.clone();
        let upsertion = tokio::task::spawn_blocking(move || credential.upsertion())
            .await
            .map_err(|error| KafkaError::Admin(error.to_string()))?;
        self.transport()
            .await?
            .admin
            .alter_user_scram_credentials(
                Vec::new(),
                vec![upsertion],
                AlterUserScramCredentialsOptions::default(),
            )
            .await?
            .into_values()
            .try_for_each(refused)
    }

    async fn delete_scram_credential(
        &self,
        user: &str,
        mechanism: ScramMechanism,
    ) -> Result<(), KafkaError> {
        let deletion = ScramCredentialDeletion {
            name: user.to_owned(),
            mechanism: mechanism.wire(),
        };
        self.transport()
            .await?
            .admin
            .alter_user_scram_credentials(
                vec![deletion],
                Vec::new(),
                AlterUserScramCredentialsOptions::default(),
            )
            .await?
            .into_values()
            .try_for_each(refused)
    }
}

impl KafkaClient {
    fn registry(&self) -> Result<&SchemaRegistryClient, KafkaError> {
        self.schema_registry
            .as_ref()
            .map(|decoder| decoder.client())
            .ok_or_else(|| KafkaError::NoSchemaRegistry(self.identity.name.clone()))
    }

    async fn alter_configs(
        &self,
        resource: ConfigResource,
        edit: &ConfigEdit,
    ) -> Result<(), KafkaError> {
        self.transport()
            .await?
            .admin
            .incremental_alter_configs(
                [(resource, edit.to_krafka())],
                IncrementalAlterConfigsOptions::default(),
            )
            .await?
            .into_values()
            .try_for_each(refused)
    }
}

fn owned(values: &[&str]) -> Vec<String> {
    values.iter().map(|&value| value.to_owned()).collect()
}

fn listed_groups(
    listed: std::collections::HashMap<i32, Result<Vec<ConsumerGroupListing>, KrafkaError>>,
) -> Result<Vec<ListedGroup>, KafkaError> {
    let mut groups = Vec::new();
    for listing in listed.into_values() {
        groups.extend(listing?.into_iter().map(ListedGroup::from_krafka));
    }
    Ok(groups)
}

fn offset_specs<Topic: AsRef<str>>(
    topics: &HashMap<Topic, Vec<i32>>,
    spec: OffsetSpec,
) -> Vec<(TopicPartition, OffsetSpec)> {
    topics
        .iter()
        .filter(|(topic, _)| validate_topic_name(topic.as_ref()).is_ok())
        .flat_map(|(topic, partitions)| {
            partitions
                .iter()
                .map(move |&partition| (TopicPartition::new(topic.as_ref(), partition), spec))
        })
        .collect()
}

fn listed_offset_parts(
    (partition, listed): (TopicPartition, Result<ListedOffset, KrafkaError>),
) -> (String, i32, Result<i64, KrafkaError>) {
    let offset = listed.map(|listed| listed.offset);
    (partition.topic, partition.partition, offset)
}

#[cfg(test)]
mod tests;
