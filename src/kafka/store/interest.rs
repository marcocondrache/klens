use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use foldhash::{HashMap, HashSet};

use tokio::time::Instant;

#[derive(Debug, Default)]
struct InterestState {
    leases: usize,
    touched_at: Option<Instant>,
}

impl InterestState {
    fn hot(&self, now: Instant, ttl: Duration) -> bool {
        self.leases > 0
            || self
                .touched_at
                .is_some_and(|at| now.saturating_duration_since(at) < ttl)
    }

    fn idle(&self) -> bool {
        self.leases == 0 && self.touched_at.is_none()
    }
}

#[derive(Debug, Clone, Default)]
struct Groups(Arc<Mutex<HashMap<Arc<str>, InterestState>>>);

impl Groups {
    // A panic mid-update can at worst leave a group hot until its lease ends,
    // so a poisoned guard still holds usable counts.
    fn lock(&self) -> MutexGuard<'_, HashMap<Arc<str>, InterestState>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[derive(Debug)]
pub struct InterestRegistry {
    groups: Groups,
    ttl: Duration,
}

impl InterestRegistry {
    pub fn new(ttl: Duration) -> Self {
        Self {
            groups: Groups::default(),
            ttl,
        }
    }

    pub fn lease_group(&self, id: &str) -> InterestLease {
        let mut groups = self.groups.lock();
        let key = match groups.get_key_value(id) {
            Some((key, _)) => Arc::clone(key),
            None => Arc::from(id),
        };
        groups.entry(Arc::clone(&key)).or_default().leases += 1;
        drop(groups);

        InterestLease {
            groups: self.groups.clone(),
            group: key,
        }
    }

    pub fn touch_group(&self, id: &Arc<str>) {
        let now = Instant::now();
        let mut groups = self.groups.lock();
        match groups.get_mut(id) {
            Some(state) => state.touched_at = Some(now),
            None => {
                groups.insert(
                    Arc::clone(id),
                    InterestState {
                        touched_at: Some(now),
                        ..InterestState::default()
                    },
                );
            }
        }
    }

    pub fn hot_groups(&self) -> HashSet<Arc<str>> {
        let now = Instant::now();
        let mut groups = self.groups.lock();
        groups.retain(|_, state| state.hot(now, self.ttl));
        groups.keys().cloned().collect()
    }

    #[cfg(test)]
    pub(crate) fn is_hot(&self, id: &str) -> bool {
        let now = Instant::now();
        self.groups
            .lock()
            .get(id)
            .is_some_and(|state| state.hot(now, self.ttl))
    }
}

#[derive(Debug)]
pub struct InterestLease {
    groups: Groups,
    group: Arc<str>,
}

impl Drop for InterestLease {
    fn drop(&mut self) {
        let mut groups = self.groups.lock();
        let Some(state) = groups.get_mut(&self.group) else {
            return;
        };
        state.leases = state.leases.saturating_sub(1);
        if state.idle() {
            groups.remove(&self.group);
        }
    }
}

#[cfg(test)]
mod tests;
