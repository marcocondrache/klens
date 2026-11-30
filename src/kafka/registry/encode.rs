use apache_avro::Schema as AvroSchema;
use apache_avro::schema::ResolvedSchema;
use apache_avro::types::Value as AvroValue;
use apache_avro::writer::datum::GenericDatumWriter;
use bytes::Bytes;
use schemreg::{encode_protobuf_wire_format, encode_wire_format};
use serde::de::IgnoredAny;
use thiserror::Error;

use super::protobuf::{ProtobufCodec, ProtobufError};
use super::{RegisteredSchema, SchemaType};
use crate::kafka::error::KafkaError;

#[derive(Debug, Error)]
enum EncodeError {
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Avro(#[from] apache_avro::Error),
    #[error(transparent)]
    Protobuf(#[from] ProtobufError),
}

impl RegisteredSchema {
    pub(crate) fn encode(
        &self,
        dependencies: &[(String, String)],
        json: &str,
    ) -> Result<Bytes, KafkaError> {
        let id = self.id.cast_unsigned();
        let framed = match self.schema_type {
            SchemaType::Json => serde_json::from_str::<IgnoredAny>(json)
                .map(|_| encode_wire_format(id, json.as_bytes()))
                .map_err(EncodeError::from),
            SchemaType::Avro => {
                avro(&self.schema, dependencies, json).map(|datum| encode_wire_format(id, &datum))
            }
            SchemaType::Protobuf => protobuf(&self.schema, dependencies, json)
                .map(|message| encode_protobuf_wire_format(id, &[0], &message)),
        };
        framed.map_err(|error| KafkaError::Unencodable {
            id: self.id,
            message: error.to_string(),
        })
    }
}

fn avro(
    schema: &str,
    dependencies: &[(String, String)],
    json: &str,
) -> Result<Vec<u8>, EncodeError> {
    let value = AvroValue::try_from(serde_json::from_str::<serde_json::Value>(json)?)?;
    let (root, named) =
        AvroSchema::parse_str_with_list(schema, dependencies.iter().map(|(_, body)| body))?;

    // The writer learns names front to back, so a schema follows those it references.
    let resolved = ResolvedSchema::new_with_schemata(named.iter().chain([&root]).collect())?;
    let datum = value.resolve_with_names(&root, resolved.get_names())?;

    let writer = GenericDatumWriter::builder(&root)
        .resolved_schemata(resolved)
        .build()?;
    Ok(writer.write_value_to_vec(datum)?)
}

fn protobuf(
    schema: &str,
    dependencies: &[(String, String)],
    json: &str,
) -> Result<Vec<u8>, EncodeError> {
    Ok(ProtobufCodec::compile(schema, dependencies)?.encode_first(json)?)
}

#[cfg(test)]
mod tests;
