use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use foldhash::{HashMap, HashMapExt, HashSet, HashSetExt};

use async_trait::async_trait;
use bytes::Bytes;
use tokio::time::{Instant, timeout_at};

use crate::kafka::error::{KafkaError, QueryError};
use crate::kafka::limits::RecordLimits;
use crate::kafka::session::ClusterSession;

use super::RecordPage;
use super::batch::{RecordBatch, SortKey};
use super::cursor::{CursorDirection, RecordCursor};
use super::obfuscate::TopicObfuscator;
use super::pipeline::{Kept, RecordPipeline};
use super::plan::{LogSpan, PartitionWindow};
use super::query::{RecordOrder, RecordQuery};

#[cfg(test)]
use super::Record;

const MAX_FILTER_PASSES: usize = 64;

#[derive(Debug, Clone)]
pub struct RawRecord {
    pub partition: i32,
    pub offset: i64,
    pub timestamp: i64,
    pub key: Option<Bytes>,
    pub value: Option<Bytes>,
    pub headers: Vec<(String, Option<Bytes>)>,
}

impl RawRecord {
    pub(super) fn size_bytes(&self) -> u64 {
        let key = self.key.as_ref().map_or(0, Bytes::len);
        let value = self.value.as_ref().map_or(0, Bytes::len);
        (key + value) as u64
    }

    pub(super) fn sort_key(&self) -> SortKey {
        SortKey {
            timestamp: self.timestamp,
            partition: self.partition,
            offset: self.offset,
        }
    }
}

#[async_trait]
pub trait ScanConsumer: Send + Sync {
    async fn reassign(&self, windows: &[PartitionWindow]) -> Result<(), KafkaError>;

    async fn poll(&self, max_wait: Duration) -> Result<Vec<RawRecord>, KafkaError>;

    async fn pause(&self, partitions: &[i32]);

    async fn seek_to_end(&self, windows: &[PartitionWindow]);

    async fn position(&self, partition: i32) -> Option<i64>;

    async fn lags(&self) -> HashMap<i32, u64>;

    async fn close(&self);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanOutcome {
    pub covered: Vec<PartitionWindow>,
    pub complete: bool,
    pub scanned: bool,
}

pub struct ScanSession {
    consumer: Box<dyn ScanConsumer>,
    pipeline: RecordPipeline,
    walk: RecordOrder,
    poll_wait: Duration,
    assigned: Vec<PartitionWindow>,
}

impl ScanSession {
    pub async fn open<S: ClusterSession + ?Sized>(
        session: &S,
        query: &RecordQuery,
        walk: RecordOrder,
        deadline: Instant,
        windows: &[PartitionWindow],
    ) -> Result<Self, KafkaError> {
        let consumer = timeout_at(deadline, session.open_scan(&query.topic, windows))
            .await
            .map_err(|_| KafkaError::Timeout)??;

        Ok(Self {
            consumer,
            pipeline: RecordPipeline::new(
                session.payload_codec(),
                query.filter.clone(),
                topic_obfuscator(session, &query.topic),
                query.schema_id,
            ),
            walk,
            poll_wait: session.scan_poll_wait(),
            assigned: windows.to_vec(),
        })
    }

    fn obfuscated(&self) -> bool {
        self.pipeline.obfuscated()
    }

    pub async fn close(self) {
        self.consumer.close().await;
    }

    async fn run(
        &mut self,
        windows: &[PartitionWindow],
        batch: &mut RecordBatch<Kept>,
        deadline: Instant,
    ) -> Result<ScanOutcome, KafkaError> {
        let mut scan = WindowScan::new(windows);
        if scan.planned == 0 {
            return Ok(scan.outcome(windows, self.walk));
        }

        if self.assigned != windows {
            match timeout_at(deadline, self.consumer.reassign(windows)).await {
                Ok(assigned) => assigned?,
                Err(_) => return Ok(scan.outcome(windows, self.walk)),
            }
            self.assigned = windows.to_vec();
        }

        while !scan.remaining.is_empty() {
            let now = Instant::now();
            if now >= deadline {
                break;
            }

            let max_wait = deadline.saturating_duration_since(now).min(self.poll_wait);
            let Ok(polled) = timeout_at(deadline, self.consumer.poll(max_wait)).await else {
                break;
            };

            let polled = polled?;
            if polled.is_empty() {
                self.settle_idle(&mut scan, deadline).await;
                // Read-ahead parked for paused partitions can fill the
                // consumer's buffer, and a full buffer stops every fetch.
                self.consumer.seek_to_end(&scan.finished(windows)).await;
                continue;
            }

            self.ingest(polled, &mut scan, batch).await;
        }

        Ok(scan.outcome(windows, self.walk))
    }

    async fn ingest(
        &self,
        polled: Vec<RawRecord>,
        scan: &mut WindowScan,
        batch: &mut RecordBatch<Kept>,
    ) {
        let mut ranked = Vec::with_capacity(polled.len());

        for raw in polled {
            let partition = raw.partition;
            if !scan.remaining.contains_key(&partition) {
                continue;
            }

            let accepted = scan.accept(partition, raw.offset);
            if !scan.remaining.contains_key(&partition) {
                self.consumer.pause(&[partition]).await;
            }
            if !accepted {
                continue;
            }

            ranked.push((scan.rank(&raw), raw));
        }

        self.pipeline.admit(batch, ranked).await;
    }

    /// An empty poll alone is not EOF: it can also follow a retriable broker
    /// error. A partition is only finished once its position or lag says so.
    async fn settle_idle(&self, scan: &mut WindowScan, deadline: Instant) {
        let mut done = Vec::new();
        let mut lags = None;
        for (&partition, window) in &scan.remaining {
            let Ok(Some(position)) = timeout_at(deadline, self.consumer.position(partition)).await
            else {
                continue;
            };
            if position >= window.end {
                done.push(partition);
                continue;
            }

            if lags.is_none() {
                let report = timeout_at(deadline, self.consumer.lags()).await;
                lags = Some(report.unwrap_or_default());
            }
            if lags.as_ref().and_then(|lags| lags.get(&partition)) == Some(&0) {
                done.push(partition);
            }
        }

        for &partition in &done {
            scan.finish(partition);
        }
        self.consumer.pause(&done).await;
    }
}

pub(super) fn topic_obfuscator<S: ClusterSession + ?Sized>(
    session: &S,
    topic: &str,
) -> Option<Arc<TopicObfuscator>> {
    session
        .obfuscation()
        .and_then(|policy| policy.for_topic(topic))
}

/// Kafka can jump over offsets in compacted logs.
struct WindowScan {
    remaining: HashMap<i32, Range<i64>>,
    completed: HashSet<i32>,
    newest: HashMap<i32, i64>,
    planned: usize,
}

impl WindowScan {
    fn new(windows: &[PartitionWindow]) -> Self {
        let remaining: HashMap<i32, Range<i64>> = windows
            .iter()
            .filter(|window| !window.is_empty())
            .map(|window| (window.partition, window.start..window.end))
            .collect();

        Self {
            planned: remaining.len(),
            remaining,
            completed: HashSet::new(),
            newest: HashMap::new(),
        }
    }

    fn accept(&mut self, partition: i32, offset: i64) -> bool {
        let Some(window) = self.remaining.get(&partition) else {
            return false;
        };

        let accepted = window.contains(&offset);
        if offset >= window.end - 1 {
            self.finish(partition);
        }
        accepted
    }

    /// CreateTime need not rise with offset. Ranking a record as no older than
    /// the records before it in its window keeps each partition's share of a
    /// page to consecutive offsets, so the cursor never steps over a record
    /// the page left out.
    fn rank(&mut self, raw: &RawRecord) -> SortKey {
        let newest = self.newest.entry(raw.partition).or_insert(raw.timestamp);
        *newest = (*newest).max(raw.timestamp);

        SortKey {
            timestamp: *newest,
            partition: raw.partition,
            offset: raw.offset,
        }
    }

    fn finished(&self, windows: &[PartitionWindow]) -> Vec<PartitionWindow> {
        windows
            .iter()
            .filter(|window| self.completed.contains(&window.partition))
            .copied()
            .collect()
    }

    fn finish(&mut self, partition: i32) {
        if self.remaining.remove(&partition).is_some() {
            self.completed.insert(partition);
        }
    }

    fn outcome(&self, windows: &[PartitionWindow], walk: RecordOrder) -> ScanOutcome {
        let covered = windows
            .iter()
            .map(|window| {
                if self.completed.contains(&window.partition) {
                    *window
                } else {
                    abandoned(window, walk)
                }
            })
            .collect();

        ScanOutcome {
            covered,
            complete: self.completed.len() == self.planned,
            scanned: !self.completed.is_empty(),
        }
    }
}

fn abandoned(window: &PartitionWindow, walk: RecordOrder) -> PartitionWindow {
    let boundary = match walk {
        RecordOrder::Newest => window.end,
        RecordOrder::Oldest => window.start,
    };

    PartitionWindow {
        partition: window.partition,
        start: boundary,
        end: boundary,
    }
}

/// A record query with its page size settled against the configured limits.
#[derive(Debug)]
pub struct PageRequest {
    query: RecordQuery,
    limit: usize,
    take: i64,
}

impl PageRequest {
    pub fn new(query: RecordQuery, limits: RecordLimits) -> Result<Self, QueryError> {
        let limit = limits.clamp_limit(query.limit)?;
        let take = limits.window_take(limit, query.searching());

        Ok(Self { query, limit, take })
    }

    pub fn query(&self) -> &RecordQuery {
        &self.query
    }

    pub fn set_cursor(&mut self, cursor: Option<RecordCursor>) {
        self.query.cursor = cursor;
    }

    pub async fn fetch<S: ClusterSession + ?Sized>(
        &self,
        session: &S,
        span: &LogSpan,
    ) -> Result<RecordPage, KafkaError> {
        let query = &self.query;
        let walk = query.walk();
        let order = query.order;
        let direction = query.direction();

        let mut cursor = query.cursor.clone();
        let mut windows = span.windows(walk, self.take, cursor.as_ref());
        if windows.is_empty() {
            return Ok(RecordPage {
                obfuscated: topic_obfuscator(session, &query.topic).is_some(),
                ..RecordPage::empty()
            });
        }

        let deadline = Instant::now() + session.consume_timeout();
        let mut scan = ScanSession::open(session, query, walk, deadline, &windows).await?;

        let max_passes = if query.searching() {
            MAX_FILTER_PASSES
        } else {
            1
        };
        let fresh = RecordCursor {
            order,
            remaining: span.start(walk),
        };
        let mut kept: Vec<Kept> = Vec::new();
        let mut complete = true;
        let mut scanned = false;

        for pass in 0..max_passes {
            let from = cursor.as_ref().unwrap_or(&fresh);
            if pass != 0 {
                windows = span.windows(walk, self.take, cursor.as_ref());
                if windows.is_empty() {
                    cursor = None;
                    break;
                }
            }

            let remaining = self.limit - kept.len();
            let mut batch = RecordBatch::new(remaining, order, direction);
            let outcome = scan.run(&windows, &mut batch, deadline).await?;
            complete &= outcome.complete;
            scanned |= outcome.scanned;

            let found = batch.into_sorted();
            let filled = found.len() >= remaining;
            let next = span.advance(
                from,
                &outcome.covered,
                &edges(found.iter().map(Kept::raw)),
                remaining,
            );
            if kept.is_empty() {
                kept = found;
            } else {
                kept.extend(found);
            }

            cursor = next;
            if filled || cursor.is_none() || Instant::now() >= deadline {
                break;
            }
        }

        if !scanned && kept.is_empty() {
            scan.close().await;
            return Err(KafkaError::Timeout);
        }

        kept.sort_unstable_by(|left, right| {
            left.raw()
                .sort_key()
                .cmp_for_order(&right.raw().sort_key(), order)
        });
        let records = scan.pipeline.render(kept, &query.topic).await;
        let obfuscated = scan.obfuscated();
        scan.close().await;

        let near = query.cursor.as_ref().and_then(|opened| span.rewind(opened));
        let (next_cursor, prev_cursor) = match direction {
            CursorDirection::Forward => (cursor, near),
            CursorDirection::Backward => (near, cursor),
        };

        Ok(RecordPage {
            records,
            complete,
            obfuscated,
            next_cursor: next_cursor.map(|cursor| cursor.to_string()),
            prev_cursor: prev_cursor.map(|cursor| cursor.to_string()),
        })
    }
}

fn edges<'a>(records: impl IntoIterator<Item = &'a RawRecord>) -> Vec<(i32, i64)> {
    records
        .into_iter()
        .map(|raw| (raw.partition, raw.offset))
        .collect()
}

#[cfg(test)]
pub async fn scan_once<S: ClusterSession + ?Sized>(
    session: &S,
    topic: &str,
    windows: &[PartitionWindow],
    limit: usize,
    order: RecordOrder,
) -> Result<Vec<Record>, KafkaError> {
    use super::query::TimestampRange;

    let query = RecordQuery {
        topic: topic.to_owned(),
        partitions: Vec::new(),
        filter: None,
        timestamps: TimestampRange::UNBOUNDED,
        limit: limit as i32,
        order,
        cursor: None,
        schema_id: None,
    };

    let deadline = Instant::now() + session.consume_timeout();
    let mut scan = ScanSession::open(session, &query, order, deadline, windows).await?;
    let mut batch = RecordBatch::new(limit, order, CursorDirection::Forward);
    let outcome = scan.run(windows, &mut batch, deadline).await;
    let records = scan.pipeline.render(batch.into_sorted(), topic).await;
    scan.close().await;

    if !outcome?.complete {
        return Err(KafkaError::Timeout);
    }
    Ok(records)
}

#[cfg(test)]
mod tests;
