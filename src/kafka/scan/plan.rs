use std::collections::BTreeMap;

use foldhash::{HashMap, HashMapExt};

use crate::kafka::metadata::Watermarks;

use super::cursor::{RecordCursor, Remaining};
use super::query::RecordOrder;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionWindow {
    pub partition: i32,
    pub start: i64,
    pub end: i64,
}

impl PartitionWindow {
    pub fn is_empty(&self) -> bool {
        self.start >= self.end
    }
}

/// The partitions a read covers and the offsets each one held when the read
/// opened.
#[derive(Debug)]
pub struct LogSpan {
    partitions: Vec<i32>,
    watermarks: HashMap<i32, Watermarks>,
}

impl LogSpan {
    pub fn new(partitions: Vec<i32>, watermarks: HashMap<i32, Watermarks>) -> Self {
        Self {
            partitions,
            watermarks,
        }
    }

    pub fn windows(
        &self,
        walk: RecordOrder,
        take: i64,
        cursor: Option<&RecordCursor>,
    ) -> Vec<PartitionWindow> {
        let remaining = cursor.map(|cursor| &cursor.remaining);

        self.partitions
            .iter()
            .filter_map(|&partition| {
                let marks = self.watermarks.get(&partition)?;
                let ending_at = |end: i64| {
                    let end = end.min(marks.high).max(marks.low);
                    (end - take.min(end - marks.low), end)
                };
                let starting_at = |start: i64| {
                    let start = start.max(marks.low).min(marks.high);
                    (start, start + take.min(marks.high - start))
                };

                let (start, end) = match (remaining, walk) {
                    (None, RecordOrder::Newest) => ending_at(marks.high),
                    (None, RecordOrder::Oldest) => starting_at(marks.low),
                    (Some(Remaining::Before(ends)), _) => ending_at(*ends.get(&partition)?),
                    (Some(Remaining::From(starts)), _) => starting_at(*starts.get(&partition)?),
                };
                let window = PartitionWindow {
                    partition,
                    start,
                    end,
                };
                (!window.is_empty()).then_some(window)
            })
            .collect()
    }

    pub fn start(&self, walk: RecordOrder) -> Remaining {
        let offsets = self
            .partitions
            .iter()
            .filter_map(|&partition| {
                let marks = self.watermarks.get(&partition)?;
                let near_end = match walk {
                    RecordOrder::Oldest => marks.low,
                    RecordOrder::Newest => marks.high,
                };
                Some((partition, near_end))
            })
            .collect();

        Remaining::walking(walk, offsets)
    }

    pub fn advance(
        &self,
        from: &RecordCursor,
        covered: &[PartitionWindow],
        kept: &[(i32, i64)],
        limit: usize,
    ) -> Option<RecordCursor> {
        let walk = from.walk();
        let returned = (kept.len() >= limit).then(|| past_furthest(walk, kept));
        let mut next = from.remaining.offsets().clone();
        for window in covered {
            let (near, far) = match walk {
                RecordOrder::Oldest => (window.start, window.end),
                RecordOrder::Newest => (window.end, window.start),
            };
            let offset = match &returned {
                Some(returned) => returned.get(&window.partition).copied().unwrap_or(near),
                None => far,
            };
            next.insert(window.partition, offset);
        }

        self.cursor(from.order, walk, next)
    }

    pub fn rewind(&self, opened: &RecordCursor) -> Option<RecordCursor> {
        let walk = opened.walk();
        let boundaries = opened.remaining.offsets();
        let back = self.partitions.iter().filter_map(|&partition| {
            let marks = self.watermarks.get(&partition)?;
            let far_end = match walk {
                RecordOrder::Oldest => marks.high,
                RecordOrder::Newest => marks.low,
            };
            let boundary = boundaries.get(&partition).copied().unwrap_or(far_end);
            Some((partition, boundary))
        });

        self.cursor(opened.order, walk.flipped(), back)
    }

    fn cursor(
        &self,
        order: RecordOrder,
        walk: RecordOrder,
        offsets: impl IntoIterator<Item = (i32, i64)>,
    ) -> Option<RecordCursor> {
        let offsets: BTreeMap<i32, i64> = offsets
            .into_iter()
            .filter(|(partition, _)| self.watermarks.contains_key(partition))
            .collect();
        let unread = offsets.iter().any(|(partition, &offset)| {
            let marks = &self.watermarks[partition];
            match walk {
                RecordOrder::Oldest => offset.max(marks.low) < marks.high,
                RecordOrder::Newest => offset.min(marks.high) > marks.low,
            }
        });

        unread.then(|| RecordCursor {
            order,
            remaining: Remaining::walking(walk, offsets),
        })
    }
}

fn past_furthest(walk: RecordOrder, kept: &[(i32, i64)]) -> HashMap<i32, i64> {
    let mut edges = HashMap::new();
    for &(partition, offset) in kept {
        let (past, further): (i64, fn(i64, i64) -> i64) = match walk {
            RecordOrder::Oldest => (offset + 1, i64::max),
            RecordOrder::Newest => (offset, i64::min),
        };
        let edge = edges.entry(partition).or_insert(past);
        *edge = further(*edge, past);
    }
    edges
}

pub fn apply_timestamp_bounds(
    watermarks: &mut HashMap<i32, Watermarks>,
    from_offsets: Option<&HashMap<i32, Option<i64>>>,
    to_offsets: Option<&HashMap<i32, Option<i64>>>,
) {
    for (partition, marks) in watermarks {
        if let Some(from_offsets) = from_offsets {
            match from_offsets.get(partition) {
                Some(Some(offset)) => marks.low = marks.low.max(*offset),
                Some(None) => marks.low = marks.high,
                None => {}
            }
        }

        if let Some(to_offsets) = to_offsets
            && let Some(offset) = to_offsets.get(partition).copied().flatten()
        {
            marks.high = marks.high.min(offset);
        }

        if marks.low > marks.high {
            marks.low = marks.high;
        }
    }
}

#[cfg(test)]
mod tests;
