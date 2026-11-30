use std::time::Duration;

use async_trait::async_trait;
use foldhash::HashMap;
use tokio::time::{Instant, sleep_until, timeout};

use crate::kafka::error::KafkaError;
use crate::kafka::limits::TailLimits;
use crate::kafka::session::ClusterSession;
use crate::kafka::store::ClusterStore;

use super::Record;
use super::batch::RecordBatch;
use super::cursor::CursorDirection;
use super::filter::CompiledFilter;
use super::pipeline::{Kept, RecordPipeline};
use super::query::RecordOrder;
use super::read::resolve_partitions;
use super::session::{RawRecord, topic_obfuscator};

#[async_trait]
pub trait TailConsumer: Send + Sync {
    async fn poll(&self, max_wait: Duration) -> Result<Vec<RawRecord>, KafkaError>;

    async fn position(&self, partition: i32) -> Option<i64>;

    async fn lags(&self) -> HashMap<i32, u64>;

    async fn seek(&self, positions: &[TailPosition]) -> Result<(), KafkaError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TailPosition {
    pub partition: i32,
    pub offset: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TailQuery {
    pub topic: String,
    pub partitions: Vec<i32>,
    pub filter: Option<CompiledFilter>,
    pub schema_id: Option<i32>,
}

impl TailQuery {
    fn searching(&self) -> bool {
        self.filter.is_some()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TailBatch {
    pub records: Vec<Record>,
    pub skipped: u64,
}

impl TailBatch {
    pub fn is_empty(&self) -> bool {
        self.records.is_empty() && self.skipped == 0
    }
}

pub struct Tail {
    consumer: Box<dyn TailConsumer>,
    pipeline: RecordPipeline,
    topic: String,
    start: Vec<TailPosition>,
    backlog: u64,
    limits: TailLimits,
    flushed: Option<Instant>,
}

impl Tail {
    pub async fn open<S: ClusterSession + ?Sized>(
        session: &S,
        store: &ClusterStore,
        query: TailQuery,
        limits: TailLimits,
    ) -> Result<Self, KafkaError> {
        let partitions =
            resolve_partitions(session, store, &query.topic, &query.partitions).await?;
        let wanted = HashMap::from_iter([(query.topic.clone(), partitions)]);
        let mut start: Vec<TailPosition> = session
            .high_watermarks(&wanted)
            .await?
            .found()
            .remove(&query.topic)
            .unwrap_or_default()
            .into_iter()
            .map(|(partition, offset)| TailPosition { partition, offset })
            .collect();
        start.sort_unstable_by_key(|position| position.partition);

        let consumer = timeout(
            session.consume_timeout(),
            session.open_tail(&query.topic, &start),
        )
        .await
        .map_err(|_| KafkaError::Timeout)??;

        let backlog = limits.backlog(query.searching());
        Ok(Self {
            consumer,
            pipeline: RecordPipeline::new(
                session.payload_codec(),
                query.filter,
                topic_obfuscator(session, &query.topic),
                query.schema_id,
            ),
            backlog,
            topic: query.topic,
            start,
            limits,
            flushed: None,
        })
    }

    pub fn start(&self) -> &[TailPosition] {
        &self.start
    }

    pub fn obfuscated(&self) -> bool {
        self.pipeline.obfuscated()
    }

    pub async fn next(&mut self) -> Result<TailBatch, KafkaError> {
        let called = Instant::now();
        let quiet_until = called + self.limits.heartbeat;
        let ready_at = self
            .flushed
            .map_or(called, |flushed| flushed + self.limits.interval);

        let mut batch = RecordBatch::new(
            self.limits.batch,
            RecordOrder::Newest,
            CursorDirection::Forward,
        );
        let mut skipped = 0;
        while batch.is_empty() {
            if Instant::now() >= quiet_until {
                return Ok(TailBatch {
                    records: Vec::new(),
                    skipped,
                });
            }
            let polled_at = Instant::now();
            let polled = self.consumer.poll(self.limits.poll_wait).await?;
            if polled.is_empty() {
                sleep_until(polled_at + self.limits.poll_wait).await;
            }
            skipped += self.ingest(polled, &mut batch).await;
            skipped += self.skip_ahead().await?;
        }

        sleep_until(ready_at).await;
        self.flushed = Some(Instant::now());
        skipped += batch.displaced() as u64;

        let mut page = batch.into_sorted();
        page.sort_unstable_by(|left, right| {
            left.raw()
                .sort_key()
                .cmp_for_order(&right.raw().sort_key(), RecordOrder::Oldest)
        });
        Ok(TailBatch {
            records: self.pipeline.render(page, &self.topic).await,
            skipped,
        })
    }

    async fn ingest(&self, polled: Vec<RawRecord>, batch: &mut RecordBatch<Kept>) -> u64 {
        let ranked = polled
            .into_iter()
            .map(|raw| (raw.sort_key(), raw))
            .collect();
        self.pipeline.admit(batch, ranked).await
    }

    async fn skip_ahead(&self) -> Result<u64, KafkaError> {
        let mut seeks = Vec::new();
        let mut skipped = 0;
        let lags = self.consumer.lags().await;

        for &TailPosition { partition, .. } in &self.start {
            let Some(&lag) = lags.get(&partition) else {
                continue;
            };
            if lag <= self.backlog {
                continue;
            }
            let Some(position) = self.consumer.position(partition).await else {
                continue;
            };

            let jump = lag - self.backlog;
            skipped += jump;
            seeks.push(TailPosition {
                partition,
                offset: position.saturating_add(jump as i64),
            });
        }

        if !seeks.is_empty() {
            self.consumer.seek(&seeks).await?;
        }
        Ok(skipped)
    }
}

#[cfg(test)]
mod tests;
