use std::sync::Arc;
use std::time::Duration;

use foldhash::{HashMap, HashMapExt, HashSet};

use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use moka::future::Cache;
use schemreg::{Schema, SchemaId, SchemaKey, SchemaRegistryClient as _, decode_wire_prefix};
use serde_json::Value;
use thiserror::Error;

use super::avro::AvroCodec;
use super::client::{Registry, SchemaRegistryClient};
use super::protobuf::{ProtobufCodec, ProtobufError};
use crate::kafka::model::SchemaType;
use crate::kafka::scan::payload::{PayloadCodec, PayloadSlot, ResolvedCodec};

#[cfg(test)]
use bytes::Bytes;

const MAX_CACHED_SCHEMAS: u64 = 10_000;
const FAILED_LOOKUP_TTL: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Framing {
    key: SchemaKey,
    payload_start: usize,
    has_wire_prefix: bool,
}

impl Framing {
    fn of(slot: &PayloadSlot) -> Option<Self> {
        if let Ok((key, payload_start)) = decode_wire_prefix(&slot.raw) {
            return Some(Self {
                key,
                payload_start,
                has_wire_prefix: true,
            });
        }

        let id = u32::try_from(slot.fallback_schema_id?).ok()?;
        Some(Self {
            key: SchemaKey::Id(SchemaId::new(id)),
            payload_start: 0,
            has_wire_prefix: false,
        })
    }
}

#[derive(Clone)]
pub(crate) struct PayloadDecoder {
    client: SchemaRegistryClient,
    codecs: Cache<SchemaKey, Resolved>,
    missing: Cache<SchemaKey, ()>,
    failed: Cache<SchemaKey, DecodeError>,
}

#[derive(Clone)]
enum Resolved {
    Avro(Arc<AvroCodec>),
    Json,
    Protobuf(Arc<ProtobufCodec>),
    Missing,
}

impl Resolved {
    fn compile(
        schema_type: SchemaType,
        source: &str,
        dependencies: &[(String, String)],
    ) -> Result<Self, DecodeError> {
        match schema_type {
            SchemaType::Avro => AvroCodec::compile(source, dependencies)
                .map(|codec| Self::Avro(Arc::new(codec)))
                .map_err(DecodeError::failed),
            SchemaType::Json => Ok(Self::Json),
            SchemaType::Protobuf => ProtobufCodec::compile(source, dependencies)
                .map(|codec| Self::Protobuf(Arc::new(codec)))
                .map_err(DecodeError::from),
        }
    }

    fn decode(&self, framing: Framing, raw: &[u8]) -> Result<Value, DecodeError> {
        let body = &raw[framing.payload_start.min(raw.len())..];

        match self {
            Self::Missing => Err(DecodeError::missing("schema id not found in registry")),
            Self::Json => serde_json::from_slice(body).map_err(DecodeError::failed),
            Self::Avro(codec) => codec.decode(body).map_err(DecodeError::failed),
            Self::Protobuf(codec) => if framing.has_wire_prefix {
                codec.decode_framed(body)
            } else {
                codec.decode_raw(body)
            }
            .map_err(DecodeError::from),
        }
    }
}

impl PayloadDecoder {
    pub(crate) fn new(client: SchemaRegistryClient, missing_ttl: Duration) -> Self {
        Self::with_ttls(client, missing_ttl, FAILED_LOOKUP_TTL)
    }

    fn with_ttls(
        client: SchemaRegistryClient,
        missing_ttl: Duration,
        failed_ttl: Duration,
    ) -> Self {
        Self {
            client,
            codecs: Cache::builder().max_capacity(MAX_CACHED_SCHEMAS).build(),
            missing: Cache::builder()
                .max_capacity(MAX_CACHED_SCHEMAS)
                .time_to_live(missing_ttl)
                .build(),
            failed: Cache::builder()
                .max_capacity(MAX_CACHED_SCHEMAS)
                .time_to_live(failed_ttl)
                .build(),
        }
    }

    pub(crate) fn client(&self) -> &SchemaRegistryClient {
        &self.client
    }

    fn registry(&self) -> &Arc<Registry> {
        self.client.registry()
    }

    async fn resolved(&self, key: SchemaKey) -> Result<Resolved, DecodeError> {
        if self.missing.get(&key).await.is_some() {
            return Ok(Resolved::Missing);
        }
        if let Some(error) = self.failed.get(&key).await {
            return Err(error);
        }

        let resolved = self.lookup(key).await;
        if let Err(error) = &resolved {
            self.failed.insert(key, error.clone()).await;
        }
        resolved
    }

    async fn lookup(&self, key: SchemaKey) -> Result<Resolved, DecodeError> {
        let schema = match self.registry().get_schema_by_key(key).await {
            Ok(schema) => schema,
            Err(error) if error.is_not_found() => {
                self.missing.insert(key, ()).await;
                return Ok(Resolved::Missing);
            }
            Err(error) => return Err(DecodeError::failed(error)),
        };

        match SchemaType::try_from(schema.schema_type).map_err(DecodeError::failed)? {
            SchemaType::Json => Ok(Resolved::Json),
            schema_type => self.compiled(key, schema_type, &schema).await,
        }
    }

    async fn compiled(
        &self,
        key: SchemaKey,
        schema_type: SchemaType,
        schema: &Schema,
    ) -> Result<Resolved, DecodeError> {
        self.codecs
            .try_get_with(key, async {
                let dependencies = self
                    .client
                    .dependencies(&schema.references)
                    .await
                    .map_err(DecodeError::failed)?;
                let source = schema.schema.to_string();
                tokio::task::spawn_blocking(move || {
                    Resolved::compile(schema_type, &source, &dependencies)
                })
                .await
                .map_err(DecodeError::failed)?
            })
            .await
            .map_err(|error| (*error).clone())
    }
}

#[async_trait]
impl PayloadCodec for PayloadDecoder {
    async fn resolve(&self, slots: &[PayloadSlot]) -> Box<dyn ResolvedCodec> {
        let (schemas, failures) = self.resolve_slots(slots).await;
        for (key, error) in failures {
            error.report(key);
        }
        Box::new(schemas)
    }
}

impl PayloadDecoder {
    async fn resolve_slots(
        &self,
        slots: &[PayloadSlot],
    ) -> (ResolvedSchemas, Vec<(SchemaKey, DecodeError)>) {
        let keys: HashSet<SchemaKey> = slots
            .iter()
            .filter_map(Framing::of)
            .map(|framing| framing.key)
            .collect();

        let mut schemas = HashMap::with_capacity(keys.len());
        let mut failures = Vec::new();
        let mut loads: FuturesUnordered<_> = keys
            .into_iter()
            .map(|key| async move { (key, self.resolved(key).await) })
            .collect();
        while let Some((key, resolved)) = loads.next().await {
            match resolved {
                Ok(resolved) => {
                    schemas.insert(key, resolved);
                }
                Err(error) => failures.push((key, error)),
            }
        }

        (ResolvedSchemas(schemas), failures)
    }
}

struct ResolvedSchemas(HashMap<SchemaKey, Resolved>);

impl ResolvedCodec for ResolvedSchemas {
    fn decode(&self, slots: &mut [PayloadSlot]) {
        for (key, error) in self.decode_slots(slots) {
            error.report(key);
        }
    }
}

impl ResolvedSchemas {
    fn decode_slots(&self, slots: &mut [PayloadSlot]) -> Vec<(SchemaKey, DecodeError)> {
        let mut failures = Vec::new();

        for slot in slots {
            let Some(framing) = Framing::of(slot) else {
                continue;
            };
            let Some(resolved) = self.0.get(&framing.key) else {
                continue;
            };

            match resolved.decode(framing, &slot.raw) {
                Ok(json) => {
                    slot.json = Some(json);
                }
                Err(error) => failures.push((framing.key, error)),
            }
        }

        failures
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Error)]
enum DecodeError {
    #[error("{0}")]
    Missing(&'static str),
    #[error("{0}")]
    Failed(String),
}

impl DecodeError {
    fn missing(message: &'static str) -> Self {
        Self::Missing(message)
    }

    fn failed(error: impl std::fmt::Display) -> Self {
        Self::Failed(error.to_string())
    }

    fn report(&self, key: SchemaKey) {
        match self {
            Self::Missing(message) => tracing::debug!(
                schema_id = %key,
                error = *message,
                "skipping schema registry payload decode"
            ),
            Self::Failed(message) => tracing::warn!(
                schema_id = %key,
                error = message.as_str(),
                "failed to decode schema registry payload"
            ),
        }
    }
}

impl From<ProtobufError> for DecodeError {
    fn from(error: ProtobufError) -> Self {
        Self::Failed(error.to_string())
    }
}

#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DecodedField {
    pub text: String,
    pub wire_schema_id: Option<i32>,
}

#[cfg(test)]
impl PayloadDecoder {
    pub(crate) async fn decode(&self, bytes: &[u8]) -> String {
        self.decode_with(bytes, None).await.text
    }

    pub(crate) async fn decode_with(
        &self,
        bytes: &[u8],
        fallback_schema_id: Option<i32>,
    ) -> DecodedField {
        let mut slots = [PayloadSlot::new(
            Bytes::copy_from_slice(bytes),
            fallback_schema_id,
        )];
        self.resolve(&slots).await.decode(&mut slots);
        let [slot] = slots;
        let decoded = slot.take();

        DecodedField {
            wire_schema_id: decoded.wire_schema_id(),
            text: decoded.into_text(),
        }
    }

    async fn decode_failure(
        &self,
        bytes: &[u8],
        fallback_schema_id: Option<i32>,
    ) -> Option<DecodeError> {
        let mut slots = [PayloadSlot::new(
            Bytes::copy_from_slice(bytes),
            fallback_schema_id,
        )];
        let (schemas, mut failures) = self.resolve_slots(&slots).await;
        failures.extend(schemas.decode_slots(&mut slots));
        failures.into_iter().next().map(|(_, error)| error)
    }
}

#[cfg(test)]
mod tests;
