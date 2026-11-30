use foldhash::{HashMap, HashMapExt};
use krafka::error::{ErrorCode, KrafkaError};

use crate::kafka::error::KafkaError;
use crate::kafka::session::OffsetLookup;

/// krafka 0.27 reports Kafka's -1 for a timestamp past the last record as
/// OffsetNotAvailable with this message. A broker sends the same code while
/// its high watermark lags after a leader election, so only the message tells
/// "no record" from a failed lookup.
const NO_RECORD: &str = "the broker reported no offset for this spec";

pub fn log_offsets(
    listed: impl IntoIterator<Item = (String, i32, Result<i64, KrafkaError>)>,
) -> OffsetLookup {
    let mut lookup = OffsetLookup::default();
    for (topic, partition, offset) in listed {
        match offset {
            Ok(offset) => lookup.insert(topic, partition, offset),
            Err(KrafkaError::Broker {
                code: ErrorCode::UnknownTopicOrPartition,
                ..
            }) => {}
            Err(error) => lookup.fail(error.into()),
        }
    }
    lookup
}

pub fn time_offsets(
    listed: impl IntoIterator<Item = (String, i32, Result<i64, KrafkaError>)>,
) -> Result<HashMap<i32, Option<i64>>, KafkaError> {
    let mut offsets = HashMap::new();
    for (_, partition, offset) in listed {
        let offset = match offset {
            Ok(offset) => Some(offset),
            Err(KrafkaError::Broker {
                code: ErrorCode::OffsetNotAvailable,
                message,
            }) if message == NO_RECORD => None,
            Err(KrafkaError::Broker {
                code: ErrorCode::UnknownTopicOrPartition,
                ..
            }) => continue,
            Err(error) => return Err(error.into()),
        };
        offsets.insert(partition, offset);
    }
    Ok(offsets)
}

#[cfg(test)]
mod tests;
