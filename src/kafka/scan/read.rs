use foldhash::HashMap;

use crate::kafka::error::KafkaError;
use crate::kafka::limits::RecordLimits;
use crate::kafka::metadata::{PartitionMetadata, Watermarks};
use crate::kafka::session::{ClusterSession, watermarks};
use crate::kafka::store::ClusterStore;

use super::plan::{LogSpan, apply_timestamp_bounds};
use super::query::{RecordAt, RecordQuery};
use super::session::PageRequest;
use super::{FoundRecord, RecordPage};

pub async fn read_page<S: ClusterSession + ?Sized>(
    session: &S,
    store: &ClusterStore,
    query: RecordQuery,
    limits: RecordLimits,
) -> Result<RecordPage, KafkaError> {
    let request = PageRequest::new(query, limits)?;
    let span = resolve_span(session, store, request.query()).await?;

    request.fetch(session, &span).await
}

pub async fn read_record<S: ClusterSession + ?Sized>(
    session: &S,
    store: &ClusterStore,
    at: RecordAt,
    limits: RecordLimits,
) -> Result<FoundRecord, KafkaError> {
    let page = read_page(session, store, at.query(), limits).await?;
    let obfuscated = page.obfuscated;

    page.records
        .into_iter()
        .find(|record| record.offset == at.offset)
        .map(|record| FoundRecord { record, obfuscated })
        .ok_or_else(|| KafkaError::UnknownOffset {
            cluster: store.name().to_owned(),
            topic: at.topic,
            partition: at.partition,
            offset: at.offset,
        })
}

pub(super) async fn resolve_span<S: ClusterSession + ?Sized>(
    session: &S,
    store: &ClusterStore,
    query: &RecordQuery,
) -> Result<LogSpan, KafkaError> {
    let partitions = resolve_partitions(session, store, &query.topic, &query.partitions).await?;
    let watermarks = window_watermarks(session, query, &partitions).await?;

    Ok(LogSpan::new(partitions, watermarks))
}

pub(super) async fn resolve_partitions<S: ClusterSession + ?Sized>(
    session: &S,
    store: &ClusterStore,
    topic: &str,
    partitions: &[i32],
) -> Result<Vec<i32>, KafkaError> {
    if let Some(topology) = store.topology.load()
        && let Some(known) = topology.topics.get(topic)
    {
        return select_partitions(store.name(), topic, partitions, &known.partitions);
    }

    store.topology.kick();
    let metadata = session.topic_metadata(topic).await?;

    select_partitions(store.name(), topic, partitions, &metadata.partitions)
}

fn select_partitions(
    cluster: &str,
    topic: &str,
    wanted: &[i32],
    partitions: &[PartitionMetadata],
) -> Result<Vec<i32>, KafkaError> {
    if wanted.is_empty() {
        return Ok(partitions.iter().map(|partition| partition.id).collect());
    }

    if let Some(&id) = wanted
        .iter()
        .find(|&&id| !partitions.iter().any(|partition| partition.id == id))
    {
        return Err(KafkaError::UnknownPartition {
            cluster: cluster.to_owned(),
            topic: topic.to_owned(),
            partition: id,
        });
    }

    let mut selected = wanted.to_vec();
    selected.sort_unstable();
    selected.dedup();
    Ok(selected)
}

async fn window_watermarks<S: ClusterSession + ?Sized>(
    session: &S,
    query: &RecordQuery,
    partitions: &[i32],
) -> Result<HashMap<i32, Watermarks>, KafkaError> {
    let wanted = HashMap::from_iter([(query.topic.clone(), partitions.to_vec())]);
    let start = query.timestamps.start_seek();
    let end = query.timestamps.end_seek();

    let seek = |timestamp: Option<i64>| async move {
        match timestamp {
            Some(timestamp) => session
                .offsets_for_times(&query.topic, partitions, timestamp)
                .await
                .map(Some),
            None => Ok(None),
        }
    };
    let (mut by_topic, from_offsets, to_offsets) =
        tokio::try_join!(watermarks(session, &wanted), seek(start), seek(end))?;
    let mut watermarks = by_topic.remove(&query.topic).unwrap_or_default();
    if start.is_none() && end.is_none() {
        return Ok(watermarks);
    }

    apply_timestamp_bounds(&mut watermarks, from_offsets.as_ref(), to_offsets.as_ref());
    Ok(watermarks)
}

#[cfg(test)]
mod tests;
