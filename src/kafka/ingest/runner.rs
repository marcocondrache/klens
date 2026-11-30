use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::time::Instant;

use crate::kafka::error::KafkaError;
use crate::kafka::store::{ClusterStore, Follower, Lane, SubjectTable, Topology};

#[async_trait]
pub trait LaneSource: Send + Sync + 'static {
    type Upstream: Upstream;
    type Table: Send + Sync + 'static;
    type Delta: Send + 'static;

    fn name(&self) -> &'static str;

    fn interval(&self) -> Duration;

    fn lane<'a>(&self, store: &'a ClusterStore) -> &'a Lane<Self::Table>;

    async fn fetch(
        &mut self,
        store: &ClusterStore,
        upstream: &Self::Upstream,
        previous: Option<&Arc<Self::Table>>,
    ) -> Result<Self::Table, KafkaError>;

    fn stale(&self, _fetched: &Self::Upstream, _latest: &Self::Upstream) -> bool {
        false
    }

    fn diff(&self, previous: Option<&Self::Table>, next: &Self::Table) -> Option<Self::Delta>;

    fn publish(
        &mut self,
        store: &ClusterStore,
        previous: Option<&Arc<Self::Table>>,
        next: &Arc<Self::Table>,
        delta: Self::Delta,
    );
}

pub trait Upstream: Send + Sync + Sized + 'static {
    fn feed(store: &ClusterStore) -> Feed<'_, Self>;
}

impl Upstream for () {
    fn feed(_store: &ClusterStore) -> Feed<'_, Self> {
        Feed::Fixed(Arc::new(()))
    }
}

impl Upstream for Topology {
    fn feed(store: &ClusterStore) -> Feed<'_, Self> {
        Feed::Lane(store.topology.follow())
    }
}

impl Upstream for SubjectTable {
    fn feed(store: &ClusterStore) -> Feed<'_, Self> {
        Feed::Lane(store.subjects.follow())
    }
}

pub enum Feed<'a, T> {
    Fixed(Arc<T>),
    Lane(Follower<'a, T>),
}

impl<T> Feed<'_, T> {
    pub(super) async fn table(&mut self) -> Arc<T> {
        match self {
            Self::Fixed(table) => Arc::clone(table),
            Self::Lane(follower) => follower.table().await,
        }
    }

    async fn commit(&mut self) -> Arc<T> {
        match self {
            Self::Fixed(_) => std::future::pending().await,
            Self::Lane(follower) => follower.commit().await,
        }
    }
}

pub async fn run<S: LaneSource>(store: Arc<ClusterStore>, mut source: S) {
    let mut upstream = S::Upstream::feed(&store);
    loop {
        let fetched = upstream.table().await;
        poll(&store, &mut source, &fetched).await;
        tokio::select! {
            () = source.lane(&store).wait(source.interval()) => {}
            () = async {
                while !source.stale(&fetched, &*upstream.commit().await) {}
            } => {}
        }
    }
}

pub(super) async fn poll<S: LaneSource>(
    store: &ClusterStore,
    source: &mut S,
    upstream: &S::Upstream,
) {
    let cluster = store.name();
    let lane = source.name();
    let previous = source.lane(store).load();
    let started = Instant::now();

    match source.fetch(store, upstream, previous.as_ref()).await {
        Ok(next) => {
            let delta = source.diff(previous.as_deref(), &next);

            // An empty first read adds no entry, so it has no delta. It still
            // commits, because lane health and the lanes that follow this one
            // wait for a first table.
            if delta.is_some() || previous.is_none() {
                let next = Arc::new(next);
                let version = source.lane(store).commit(Arc::clone(&next));
                if let Some(delta) = delta {
                    source.publish(store, previous.as_ref(), &next, delta);
                }
                tracing::debug!(cluster = %cluster, lane, version, "lane committed");
            }

            source.lane(store).record_poll(started.elapsed(), None);
        }
        Err(error) => {
            let error = error.to_string();
            tracing::warn!(cluster = %cluster, lane, error = error.as_str(), "lane poll failed");
            source
                .lane(store)
                .record_poll(started.elapsed(), Some(error));
        }
    }
}

#[cfg(test)]
mod tests;
