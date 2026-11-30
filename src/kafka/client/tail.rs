use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use foldhash::HashMap;
use krafka::consumer::{AutoOffsetReset, Consumer, TopicPartition};

use crate::kafka::error::KafkaError;
use crate::kafka::model::{RawRecord, TailConsumer, TailPosition};

use super::scan::{ReaderConfig, raw_record, reader, retire};
use super::transport::Connector;

/// Each tail reads over a connection pool of its own, so a fetch the broker
/// holds open never queues the cluster's other requests behind it.
pub(super) struct TailLease {
    topic: String,
    consumer: Arc<Consumer>,
}

impl TailLease {
    pub(super) async fn open(
        connector: &Connector,
        topic: &str,
        start: &[TailPosition],
        config: ReaderConfig,
    ) -> Result<Self, KafkaError> {
        let offsets = start
            .iter()
            .map(|position| (position.partition, position.offset));
        let kafka = connector.connect().await?;
        let consumer = reader(&kafka, topic, offsets, config)
            .auto_offset_reset(AutoOffsetReset::Latest)
            .build()
            .await?;
        let consumer = Arc::new(consumer);

        let partitions = start.iter().map(|position| position.partition).collect();
        if let Err(error) = consumer.assign(topic, partitions).await {
            retire(consumer);
            return Err(error.into());
        }

        Ok(Self {
            topic: topic.to_owned(),
            consumer,
        })
    }
}

#[async_trait]
impl TailConsumer for TailLease {
    async fn poll(&self, max_wait: Duration) -> Result<Vec<RawRecord>, KafkaError> {
        let polled = self.consumer.poll(max_wait).await?;
        Ok(polled.into_iter().map(raw_record).collect())
    }

    async fn position(&self, partition: i32) -> Option<i64> {
        self.consumer.position(&self.topic, partition).await
    }

    async fn lags(&self) -> HashMap<i32, u64> {
        self.consumer
            .lag()
            .await
            .into_iter()
            .filter(|(partition, _)| partition.topic == self.topic)
            .filter_map(|(partition, lag)| Some((partition.partition, lag.lag?)))
            .collect()
    }

    async fn seek(&self, positions: &[TailPosition]) -> Result<(), KafkaError> {
        let offsets = positions.iter().map(|position| {
            (
                TopicPartition::new(self.topic.as_str(), position.partition),
                position.offset,
            )
        });
        Ok(self.consumer.seek_many(offsets).await?)
    }
}

impl Drop for TailLease {
    fn drop(&mut self) {
        retire(Arc::clone(&self.consumer));
    }
}

#[cfg(test)]
mod tests;
