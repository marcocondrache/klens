use jiff::Timestamp;

use crate::kafka::error::QueryError;
use crate::kafka::scan::cursor::{CursorDirection, RecordCursor};
use crate::kafka::scan::filter::CompiledFilter;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordOrder {
    Newest,
    Oldest,
}

impl RecordOrder {
    pub fn flipped(self) -> Self {
        match self {
            Self::Newest => Self::Oldest,
            Self::Oldest => Self::Newest,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordQuery {
    pub topic: String,
    pub partitions: Vec<i32>,
    pub filter: Option<CompiledFilter>,
    pub timestamps: TimestampRange,
    pub limit: i32,
    pub order: RecordOrder,
    pub cursor: Option<RecordCursor>,
    pub schema_id: Option<i32>,
}

impl RecordQuery {
    pub fn walk(&self) -> RecordOrder {
        self.cursor.as_ref().map_or(self.order, RecordCursor::walk)
    }

    pub fn direction(&self) -> CursorDirection {
        self.cursor
            .as_ref()
            .map_or(CursorDirection::Forward, RecordCursor::direction)
    }

    pub fn searching(&self) -> bool {
        self.filter.is_some()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordAt {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub schema_id: Option<i32>,
}

impl RecordAt {
    /// Kafka returns the first record at or after the offset, so the caller
    /// still checks the offset it got back.
    pub fn query(&self) -> RecordQuery {
        RecordQuery {
            topic: self.topic.clone(),
            partitions: vec![self.partition],
            filter: None,
            timestamps: TimestampRange::UNBOUNDED,
            limit: 1,
            order: RecordOrder::Oldest,
            cursor: Some(RecordCursor::at(
                RecordOrder::Oldest,
                self.partition,
                self.offset,
            )),
            schema_id: self.schema_id,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimestampRange {
    from: Option<Timestamp>,
    to: Option<Timestamp>,
}

impl TimestampRange {
    pub const UNBOUNDED: Self = Self {
        from: None,
        to: None,
    };

    pub fn new(from: Option<Timestamp>, to: Option<Timestamp>) -> Result<Self, QueryError> {
        if let (Some(from), Some(to)) = (from, to)
            && from > to
        {
            return Err(QueryError::InvertedTimestampRange);
        }
        Ok(Self { from, to })
    }

    pub fn start_seek(self) -> Option<i64> {
        self.from.map(Timestamp::as_millisecond)
    }

    /// Kafka seeks to the first offset at or after a timestamp, so the end
    /// seeks one millisecond past it to keep records stamped `to`.
    pub fn end_seek(self) -> Option<i64> {
        self.to.map(|to| to.as_millisecond().saturating_add(1))
    }
}

#[cfg(test)]
mod tests;
