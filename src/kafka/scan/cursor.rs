use std::collections::BTreeMap;
use std::fmt::{Display, Formatter};

use crate::kafka::error::QueryError;

use super::query::RecordOrder;

const VERSION: &str = "v2";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CursorDirection {
    Forward,
    Backward,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordCursor {
    pub order: RecordOrder,
    pub remaining: Remaining,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Remaining {
    From(BTreeMap<i32, i64>),
    Before(BTreeMap<i32, i64>),
}

impl Remaining {
    pub fn walking(walk: RecordOrder, offsets: BTreeMap<i32, i64>) -> Self {
        match walk {
            RecordOrder::Oldest => Self::From(offsets),
            RecordOrder::Newest => Self::Before(offsets),
        }
    }

    pub fn walk(&self) -> RecordOrder {
        match self {
            Self::From(_) => RecordOrder::Oldest,
            Self::Before(_) => RecordOrder::Newest,
        }
    }

    pub fn offsets(&self) -> &BTreeMap<i32, i64> {
        match self {
            Self::From(offsets) | Self::Before(offsets) => offsets,
        }
    }
}

impl RecordCursor {
    /// The first page includes the record at `offset` in either order.
    pub fn at(order: RecordOrder, partition: i32, offset: i64) -> Self {
        let near_end = match order {
            RecordOrder::Oldest => offset,
            RecordOrder::Newest => offset.saturating_add(1),
        };
        Self {
            order,
            remaining: Remaining::walking(order, BTreeMap::from([(partition, near_end)])),
        }
    }

    pub fn walk(&self) -> RecordOrder {
        self.remaining.walk()
    }

    pub fn direction(&self) -> CursorDirection {
        if self.walk() == self.order {
            CursorDirection::Forward
        } else {
            CursorDirection::Backward
        }
    }

    pub fn parse(value: &str) -> Result<Self, QueryError> {
        let trimmed = value.trim();
        let mut parts = trimmed.splitn(4, ':');
        let (Some(VERSION), Some(order), Some(direction)) =
            (parts.next(), parts.next(), parts.next())
        else {
            return Err(QueryError::InvalidCursor);
        };

        let order = match order {
            "n" => RecordOrder::Newest,
            "o" => RecordOrder::Oldest,
            _ => return Err(QueryError::InvalidCursor),
        };
        let walk = match direction {
            "f" => order,
            "b" => order.flipped(),
            _ => return Err(QueryError::InvalidCursor),
        };

        let mut offsets = BTreeMap::new();
        for part in parts.next().unwrap_or_default().split(',') {
            if part.is_empty() {
                continue;
            }
            let (partition, offset) = part.split_once(':').ok_or(QueryError::InvalidCursor)?;
            let partition: i32 = partition.parse().map_err(|_| QueryError::InvalidCursor)?;
            let offset: i64 = offset.parse().map_err(|_| QueryError::InvalidCursor)?;
            if offset < 0 || offsets.insert(partition, offset).is_some() {
                return Err(QueryError::InvalidCursor);
            }
        }

        Ok(Self {
            order,
            remaining: Remaining::walking(walk, offsets),
        })
    }

    pub fn validate_for(&self, order: RecordOrder) -> Result<(), QueryError> {
        if self.order == order {
            Ok(())
        } else {
            Err(QueryError::InvalidCursor)
        }
    }
}

impl Display for RecordCursor {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        let order = match self.order {
            RecordOrder::Newest => "n",
            RecordOrder::Oldest => "o",
        };
        let direction = match self.direction() {
            CursorDirection::Forward => "f",
            CursorDirection::Backward => "b",
        };
        write!(formatter, "{VERSION}:{order}:{direction}:")?;
        for (index, (partition, offset)) in self.remaining.offsets().iter().enumerate() {
            let separator = if index == 0 { "" } else { "," };
            write!(formatter, "{separator}{partition}:{offset}")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
