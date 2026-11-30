use std::time::{Duration, Instant};

use async_trait::async_trait;
use moka::Expiry;
use moka::future::Cache;
use tower_sessions::cookie::time::OffsetDateTime;
use tower_sessions::session::{Id, Record};
use tower_sessions::session_store::{self, SessionStore};

/// `MemoryStore` only hides an expired record, so every ended session would
/// stay resident for the life of the process.
#[derive(Clone, Debug)]
pub(crate) struct ExpiringStore(Cache<Id, Record>);

struct UntilExpiry;

impl Expiry<Id, Record> for UntilExpiry {
    fn expire_after_create(&self, _: &Id, record: &Record, _: Instant) -> Option<Duration> {
        let left = record.expiry_date - OffsetDateTime::now_utc();
        Some(left.try_into().unwrap_or_default())
    }

    fn expire_after_update(
        &self,
        id: &Id,
        record: &Record,
        updated_at: Instant,
        _: Option<Duration>,
    ) -> Option<Duration> {
        self.expire_after_create(id, record, updated_at)
    }
}

impl ExpiringStore {
    pub(crate) fn contains(&self, id: &Id) -> bool {
        self.0.contains_key(id)
    }
}

impl Default for ExpiringStore {
    fn default() -> Self {
        Self(Cache::builder().expire_after(UntilExpiry).build())
    }
}

#[async_trait]
impl SessionStore for ExpiringStore {
    async fn create(&self, record: &mut Record) -> session_store::Result<()> {
        loop {
            let entry = self.0.entry(record.id).or_insert(record.clone()).await;
            if entry.is_fresh() {
                return Ok(());
            }
            record.id = Id::default();
        }
    }

    async fn save(&self, record: &Record) -> session_store::Result<()> {
        self.0.insert(record.id, record.clone()).await;
        Ok(())
    }

    async fn load(&self, id: &Id) -> session_store::Result<Option<Record>> {
        Ok(self.0.get(id).await)
    }

    async fn delete(&self, id: &Id) -> session_store::Result<()> {
        self.0.invalidate(id).await;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
