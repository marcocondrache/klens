use std::num::{NonZeroU32, NonZeroUsize};
use std::time::Duration;

use serde::Deserialize;

use super::{at_least_one_second, duration};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Tuning {
    pub kafka: KafkaTuning,
    pub schema_registry: SchemaRegistryTuning,
    pub scan: ScanTuning,
    pub records: RecordLimits,
    pub tail: TailTuning,
    pub ingest: IngestTuning,
    pub mcp: McpTuning,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct KafkaTuning {
    #[serde(deserialize_with = "duration")]
    pub connect_timeout: Duration,
    /// Raised to `connect_timeout` if smaller.
    #[serde(deserialize_with = "duration")]
    pub request_timeout: Duration,
    /// How long one record page or tail open may read.
    #[serde(deserialize_with = "duration")]
    pub consume_timeout: Duration,
    /// Per broker connection.
    pub max_in_flight_requests: NonZeroUsize,
    pub max_response_mib: NonZeroUsize,
}

impl KafkaTuning {
    pub fn max_response_bytes(&self) -> usize {
        self.max_response_mib.get().saturating_mul(1024 * 1024)
    }
}

impl Default for KafkaTuning {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(10),
            consume_timeout: Duration::from_secs(5),
            max_in_flight_requests: nonzero(32),
            max_response_mib: nonzero(32),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SchemaRegistryTuning {
    #[serde(deserialize_with = "duration")]
    pub timeout: Duration,
    pub subject_fetch_concurrency: NonZeroUsize,
    #[serde(deserialize_with = "duration")]
    pub missing_schema_ttl: Duration,
}

impl Default for SchemaRegistryTuning {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(5),
            subject_fetch_concurrency: nonzero(8),
            missing_schema_ttl: Duration::from_secs(60),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ScanTuning {
    /// Idle scan consumers kept per topic.
    pub pool_per_topic: NonZeroUsize,
    /// Idle scan consumers kept across all topics.
    pub pool_total: NonZeroUsize,
    #[serde(deserialize_with = "at_least_one_second")]
    pub pool_idle_ttl: Duration,
    #[serde(deserialize_with = "duration")]
    pub poll_wait: Duration,
}

impl Default for ScanTuning {
    fn default() -> Self {
        Self {
            pool_per_topic: nonzero(2),
            pool_total: nonzero(16),
            pool_idle_ttl: Duration::from_secs(60),
            poll_wait: Duration::from_millis(100),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RecordLimits {
    /// The most records one page may ask for.
    pub max_limit: NonZeroUsize,
    /// The fewest offsets read from each partition.
    pub min_window: usize,
    pub window_multiplier: usize,
    pub search_window_multiplier: usize,
}

impl Default for RecordLimits {
    fn default() -> Self {
        Self {
            max_limit: nonzero(500),
            min_window: 4,
            window_multiplier: 2,
            search_window_multiplier: 8,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TailTuning {
    pub batch_limit: NonZeroUsize,
    /// The least time between frames.
    #[serde(deserialize_with = "duration")]
    pub interval: Duration,
    #[serde(deserialize_with = "duration")]
    pub poll_wait: Duration,
    /// Live tails served at once, across every cluster.
    pub max_live: usize,
}

impl Default for TailTuning {
    fn default() -> Self {
        Self {
            batch_limit: nonzero(100),
            interval: Duration::from_millis(250),
            poll_wait: Duration::from_millis(500),
            max_live: 32,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct IngestTuning {
    #[serde(deserialize_with = "at_least_one_second")]
    pub topology: Duration,
    #[serde(deserialize_with = "at_least_one_second")]
    pub high_watermark: Duration,
    /// How often the watermark lane rereads low watermarks.
    #[serde(deserialize_with = "at_least_one_second")]
    pub low_watermark: Duration,
    #[serde(deserialize_with = "at_least_one_second")]
    pub config: Duration,
    #[serde(deserialize_with = "at_least_one_second")]
    pub subjects: Duration,
    #[serde(deserialize_with = "at_least_one_second")]
    pub log_dirs: Duration,
    #[serde(deserialize_with = "at_least_one_second")]
    pub acls: Duration,
    #[serde(deserialize_with = "at_least_one_second")]
    pub quotas: Duration,
    #[serde(deserialize_with = "at_least_one_second")]
    pub scram_users: Duration,
    /// How often the offset lane wakes to see which groups are due.
    #[serde(deserialize_with = "at_least_one_second")]
    pub offset_tick: Duration,
    /// For groups someone is looking at.
    #[serde(deserialize_with = "at_least_one_second")]
    pub fast_offset: Duration,
    /// For every other group.
    #[serde(deserialize_with = "at_least_one_second")]
    pub slow_offset: Duration,
    pub offset_fetch_concurrency: NonZeroUsize,
    /// How long a viewed group stays on `fast_offset`.
    #[serde(deserialize_with = "duration")]
    pub interest_ttl: Duration,
    /// An idle topic's rate drops to zero after this.
    #[serde(deserialize_with = "duration")]
    pub idle_heartbeat: Duration,
    /// Older watermark samples do not count toward a rate.
    #[serde(deserialize_with = "duration")]
    pub max_sample_gap: Duration,
}

impl Default for IngestTuning {
    fn default() -> Self {
        Self {
            topology: Duration::from_secs(10),
            high_watermark: Duration::from_secs(3),
            low_watermark: Duration::from_secs(30),
            config: Duration::from_secs(60),
            subjects: Duration::from_secs(30),
            log_dirs: Duration::from_secs(60),
            acls: Duration::from_secs(60),
            quotas: Duration::from_secs(60),
            scram_users: Duration::from_secs(60),
            offset_tick: Duration::from_secs(1),
            fast_offset: Duration::from_secs(2),
            slow_offset: Duration::from_secs(20),
            offset_fetch_concurrency: nonzero(32),
            interest_ttl: Duration::from_secs(30),
            idle_heartbeat: Duration::from_secs(15),
            max_sample_gap: Duration::from_secs(15),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct McpTuning {
    /// MCP tool calls served at once, across every client. A call past it
    /// is refused rather than queued.
    pub max_concurrent_calls: NonZeroUsize,
    /// Calls a minute to the MCP tools that make klens read more from Kafka or
    /// change it, such as klens_group_describe. A call past it is refused.
    /// Every MCP client shares it.
    pub live_calls_per_minute: NonZeroU32,
}

impl Default for McpTuning {
    fn default() -> Self {
        Self {
            max_concurrent_calls: nonzero(16),
            live_calls_per_minute: nonzero_u32(30),
        }
    }
}

const fn nonzero(count: usize) -> NonZeroUsize {
    NonZeroUsize::new(count).expect("a default count is not zero")
}

const fn nonzero_u32(count: u32) -> NonZeroU32 {
    NonZeroU32::new(count).expect("a default count is not zero")
}

#[cfg(test)]
mod tests;
