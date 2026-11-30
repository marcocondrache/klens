use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use foldhash::{HashMap, HashMapExt};

use super::bus::TopicRate;

#[derive(Debug)]
pub struct RateStore {
    topic_rates: RwLock<HashMap<Arc<str>, f64>>,
}

impl Default for RateStore {
    fn default() -> Self {
        Self {
            topic_rates: RwLock::new(HashMap::new()),
        }
    }
}

impl RateStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns whether the stored rate changed.
    pub fn set(&self, topic: &Arc<str>, rate: f64) -> bool {
        replace(&mut self.rates_mut(), topic, rate)
    }

    /// Stores every rate under one lock and keeps only the ones that changed.
    pub fn keep_changed(&self, updates: &mut Vec<TopicRate>) {
        let mut rates = self.rates_mut();
        updates.retain(|update| replace(&mut rates, &update.topic, update.rate));
    }

    pub fn get(&self, topic: &str) -> Option<f64> {
        self.rates().get(topic).copied()
    }

    pub fn retain(&self, live: impl Fn(&str) -> bool) {
        self.rates_mut().retain(|topic, _| live(topic));
    }

    // A rate is replaced whole, so a guard a panic poisoned still holds
    // readable rates.
    fn rates(&self) -> RwLockReadGuard<'_, HashMap<Arc<str>, f64>> {
        self.topic_rates
            .read()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn rates_mut(&self) -> RwLockWriteGuard<'_, HashMap<Arc<str>, f64>> {
        self.topic_rates
            .write()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

fn replace(rates: &mut HashMap<Arc<str>, f64>, topic: &Arc<str>, rate: f64) -> bool {
    match rates.get_mut(topic) {
        Some(slot) => std::mem::replace(slot, rate) != rate,
        None => {
            rates.insert(Arc::clone(topic), rate);
            true
        }
    }
}

#[cfg(test)]
mod tests;
