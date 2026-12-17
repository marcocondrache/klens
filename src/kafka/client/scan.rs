use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use foldhash::HashMap;
use krafka::Kafka;
use krafka::consumer::{
    AutoOffsetReset, Consumer, ConsumerBuilder, ConsumerRecord, TopicPartition,
};

use crate::config::Tuning;
use crate::kafka::error::KafkaError;
use crate::kafka::model::{PartitionWindow, RawRecord, ScanConsumer};

use super::pool::{ScanPool, assign};

const MIN_FETCH_WAIT: Duration = Duration::from_millis(1);
/// A scan reads offsets that already exist, so only the fetch krafka sends ahead
/// from the log end ever waits, and the next window queues behind that one.
const MAX_SCAN_FETCH_WAIT: Duration = Duration::from_millis(10);
/// Kafka carries the size as an `i32`, and krafka refuses a larger one.
const MAX_FETCH_BYTES: usize = i32::MAX as usize;
const RETIRE_GRACE: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy)]
pub(super) struct ReaderConfig {
    fetch_wait: Duration,
    page_limit: usize,
    fetch_max_bytes: usize,
}

impl ReaderConfig {
    pub(super) fn for_scans(tuning: &Tuning) -> Self {
        Self::new(tuning, tuning.scan.poll_wait.min(MAX_SCAN_FETCH_WAIT))
    }

    pub(super) fn new(tuning: &Tuning, fetch_wait: Duration) -> Self {
        Self {
            fetch_wait: fetch_wait.max(MIN_FETCH_WAIT),
            page_limit: tuning.records.max_limit.get(),
            // krafka's 50 MB default is wider than the frame the connection
            // now accepts, which would make a busy fetch unreadable.
            fetch_max_bytes: (tuning.kafka.max_response_bytes() / 2).min(MAX_FETCH_BYTES),
        }
    }
}

pub(super) fn reader(
    kafka: &Kafka,
    topic: &str,
    start: impl IntoIterator<Item = (i32, i64)>,
    config: ReaderConfig,
) -> ConsumerBuilder {
    kafka
        .consumer_without_group()
        .enable_auto_commit(false)
        .metrics_push(false)
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .fetch_max_wait(config.fetch_wait)
        .max_poll_records(config.page_limit)
        .max_buffered_records(Some(config.page_limit.saturating_mul(2)))
        .fetch_max_bytes(config.fetch_max_bytes)
        .initial_offsets(
            start
                .into_iter()
                .map(|(partition, offset)| (TopicPartition::new(topic, partition), offset)),
        )
}

/// A broker that stops answering would hold a close open for good, so the
/// close gets a grace period.
pub(super) fn retire(consumer: Arc<Consumer>) {
    tokio::spawn(async move {
        let _ = tokio::time::timeout(RETIRE_GRACE, consumer.close()).await;
    });
}

pub(super) fn raw_record(message: ConsumerRecord) -> RawRecord {
    RawRecord {
        partition: message.partition,
        offset: message.offset,
        timestamp: message.timestamp,
        key: message.key,
        value: message.value,
        headers: message.headers,
    }
}

pub(super) struct ScanLease {
    pool: Arc<ScanPool>,
    topic: String,
    consumer: Arc<Consumer>,
    reusable: AtomicBool,
    released: AtomicBool,
}

impl ScanLease {
    pub(super) fn new(pool: Arc<ScanPool>, topic: &str, consumer: Arc<Consumer>) -> Self {
        Self {
            pool,
            topic: topic.to_owned(),
            consumer,
            reusable: AtomicBool::new(true),
            released: AtomicBool::new(false),
        }
    }

    fn poison<T>(&self, result: Result<T, KafkaError>) -> Result<T, KafkaError> {
        if result.is_err() {
            self.reusable.store(false, Ordering::SeqCst);
        }
        result
    }

    fn release(&self) {
        if self.released.swap(true, Ordering::SeqCst) {
            return;
        }
        self.pool.release(
            &self.topic,
            Arc::clone(&self.consumer),
            self.reusable.load(Ordering::SeqCst),
        );
    }
}

#[async_trait]
impl ScanConsumer for ScanLease {
    async fn reassign(&self, windows: &[PartitionWindow]) -> Result<(), KafkaError> {
        self.poison(assign(&self.consumer, &self.topic, windows).await)
    }

    async fn poll(&self, max_wait: Duration) -> Result<Vec<RawRecord>, KafkaError> {
        let polled = self.poison(self.consumer.poll(max_wait).await.map_err(KafkaError::from))?;

        Ok(polled.into_iter().map(raw_record).collect())
    }

    async fn pause(&self, partitions: &[i32]) {
        self.consumer.pause(&self.topic, partitions).await;
    }

    async fn seek_to_end(&self, windows: &[PartitionWindow]) {
        let ends = windows.iter().map(|window| {
            (
                TopicPartition::new(self.topic.as_str(), window.partition),
                window.end,
            )
        });
        let _ = self.poison(
            self.consumer
                .seek_many(ends)
                .await
                .map_err(KafkaError::from),
        );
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

    async fn close(&self) {
        self.release();
    }
}

impl Drop for ScanLease {
    fn drop(&mut self) {
        self.release();
    }
}

#[cfg(test)]
mod tests;
