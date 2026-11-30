use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{PoisonError, RwLock, RwLockWriteGuard};
use std::time::Duration;

use arc_swap::ArcSwapOption;
use jiff::Timestamp;
use tokio::sync::{Notify, watch};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LaneHealth {
    pub updated_at: Option<Timestamp>,
    pub checked_at: Option<Timestamp>,
    pub last_error: Option<String>,
    pub last_poll_ms: Option<u64>,
}

impl LaneHealth {
    pub fn healthy(&self) -> bool {
        self.last_error.is_none() && self.updated_at.is_some()
    }
}

const REFRESH_BACKOFF: Duration = Duration::from_millis(50);
const REFRESH_BACKOFF_MAX: Duration = Duration::from_secs(1);

pub struct Lane<T> {
    table: ArcSwapOption<T>,
    version: AtomicU64,
    health: RwLock<LaneHealth>,
    kick: Notify,
    refresh: AtomicBool,
    commits: watch::Sender<()>,
    polls: watch::Sender<()>,
}

impl<T> Default for Lane<T> {
    fn default() -> Self {
        Self {
            table: ArcSwapOption::new(None),
            version: AtomicU64::new(0),
            health: RwLock::new(LaneHealth::default()),
            kick: Notify::new(),
            refresh: AtomicBool::new(false),
            commits: watch::Sender::new(()),
            polls: watch::Sender::new(()),
        }
    }
}

impl<T> std::fmt::Debug for Lane<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Lane")
            .field("version", &self.version())
            .field("health", &self.health())
            .finish_non_exhaustive()
    }
}

impl<T> Lane<T> {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn load(&self) -> Option<Arc<T>> {
        self.table.load_full()
    }

    pub fn version(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }

    pub fn ready(&self) -> bool {
        self.version() > 0
    }

    pub fn commit(&self, next: Arc<T>) -> u64 {
        self.table.store(Some(next));
        let version = self.version.fetch_add(1, Ordering::AcqRel) + 1;
        self.health_mut().updated_at = Some(Timestamp::now());
        self.commits.send_replace(());
        version
    }

    pub fn record_poll(&self, elapsed: Duration, error: Option<String>) {
        let mut health = self.health_mut();
        health.last_poll_ms = Some(elapsed.as_millis() as u64);
        if error.is_none() {
            health.checked_at = Some(Timestamp::now());
        }
        health.last_error = error;
        drop(health);
        self.polls.send_replace(());
    }

    pub fn health(&self) -> LaneHealth {
        self.health
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    // Each field is written whole, so a guard a panic poisoned still holds a
    // readable report.
    fn health_mut(&self) -> RwLockWriteGuard<'_, LaneHealth> {
        self.health.write().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn kick(&self) {
        self.kick.notify_one();
    }

    pub async fn wait(&self, interval: Duration) {
        tokio::select! {
            () = tokio::time::sleep(interval) => {}
            () = self.kick.notified() => {}
        }
    }

    /// True once after `refresh_until` asked for a poll, so a source that
    /// serves part of its table from a cache reads all of it again.
    pub fn take_refresh(&self) -> bool {
        self.refresh.swap(false, Ordering::AcqRel)
    }

    pub async fn refresh_until(&self, done: impl Fn(&T) -> bool) {
        let shows = || self.load().is_some_and(|table| done(&table));
        let mut polls = self.polls.subscribe();
        let mut backoff = REFRESH_BACKOFF;
        while !shows() {
            polls.mark_unchanged();
            self.refresh.store(true, Ordering::Release);
            self.kick();
            polls.changed().await.expect("a lane outlives its watchers");
            if self.health().last_error.is_some() || shows() {
                return;
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(REFRESH_BACKOFF_MAX);
        }
    }

    pub fn follow(&self) -> Follower<'_, T> {
        Follower {
            lane: self,
            commits: self.commits.subscribe(),
        }
    }
}

/// Reads a value no lane keeps until `done` holds or a read fails, pausing
/// between reads as `Lane::refresh_until` does between polls.
pub async fn reread_until<T, E, Read>(read: impl Fn() -> Read, done: impl Fn(&T) -> bool)
where
    Read: Future<Output = Result<T, E>>,
{
    let mut backoff = REFRESH_BACKOFF;
    while read().await.is_ok_and(|value| !done(&value)) {
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(REFRESH_BACKOFF_MAX);
    }
}

pub struct Follower<'a, T> {
    lane: &'a Lane<T>,
    commits: watch::Receiver<()>,
}

impl<T> Follower<'_, T> {
    pub async fn table(&mut self) -> Arc<T> {
        loop {
            self.commits.mark_unchanged();
            if let Some(table) = self.lane.load() {
                return table;
            }
            self.commits
                .changed()
                .await
                .expect("a lane outlives its followers");
        }
    }

    pub async fn commit(&mut self) -> Arc<T> {
        self.commits
            .changed()
            .await
            .expect("a lane outlives its followers");
        self.table().await
    }
}

#[cfg(test)]
mod tests;
