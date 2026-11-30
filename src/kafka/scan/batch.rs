use std::cmp::Ordering;
use std::collections::BinaryHeap;

use super::cursor::CursorDirection;
use super::query::RecordOrder;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SortKey {
    pub timestamp: i64,
    pub partition: i32,
    pub offset: i64,
}

impl SortKey {
    pub fn cmp_for_order(&self, other: &Self, order: RecordOrder) -> Ordering {
        match order {
            RecordOrder::Newest => self
                .timestamp
                .cmp(&other.timestamp)
                .reverse()
                .then(self.partition.cmp(&other.partition))
                .then(self.offset.cmp(&other.offset).reverse()),
            RecordOrder::Oldest => self
                .timestamp
                .cmp(&other.timestamp)
                .then(self.partition.cmp(&other.partition))
                .then(self.offset.cmp(&other.offset)),
        }
    }

    fn rank(&self, other: &Self, order: RecordOrder, direction: CursorDirection) -> Ordering {
        match direction {
            CursorDirection::Forward => self.cmp_for_order(other, order),
            CursorDirection::Backward => other.cmp_for_order(self, order),
        }
    }
}

pub struct RecordBatch<T> {
    entries: BinaryHeap<Entry<T>>,
    limit: usize,
    order: RecordOrder,
    direction: CursorDirection,
    seen: usize,
}

impl<T> RecordBatch<T> {
    pub fn new(limit: usize, order: RecordOrder, direction: CursorDirection) -> Self {
        Self {
            entries: BinaryHeap::new(),
            limit,
            order,
            direction,
            seen: 0,
        }
    }

    pub fn is_full(&self) -> bool {
        self.entries.len() >= self.limit
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn displaced(&self) -> usize {
        self.seen - self.entries.len()
    }

    pub fn admits(&self, key: &SortKey) -> bool {
        if self.limit == 0 {
            return false;
        }
        if !self.is_full() {
            return true;
        }
        self.entries
            .peek()
            .is_none_or(|worst| key.rank(&worst.key, self.order, self.direction) == Ordering::Less)
    }

    pub fn push(&mut self, key: SortKey, value: T) {
        if self.limit == 0 {
            return;
        }

        let entry = Entry {
            key,
            value,
            order: self.order,
            direction: self.direction,
            sequence: self.seen,
        };
        self.seen += 1;

        if self.entries.len() < self.limit {
            self.entries.push(entry);
        } else if let Some(mut worst) = self.entries.peek_mut()
            && entry < *worst
        {
            *worst = entry;
        }
    }

    pub fn take(&mut self) -> Self {
        let empty = Self::new(self.limit, self.order, self.direction);
        std::mem::replace(self, empty)
    }

    pub fn into_sorted(self) -> Vec<T> {
        self.entries
            .into_sorted_vec()
            .into_iter()
            .map(|entry| entry.value)
            .collect()
    }
}

struct Entry<T> {
    key: SortKey,
    value: T,
    order: RecordOrder,
    direction: CursorDirection,
    sequence: usize,
}

impl<T> Ord for Entry<T> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key
            .rank(&other.key, self.order, self.direction)
            .then(self.sequence.cmp(&other.sequence))
    }
}

impl<T> PartialOrd for Entry<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T> PartialEq for Entry<T> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl<T> Eq for Entry<T> {}

#[cfg(test)]
mod tests;
