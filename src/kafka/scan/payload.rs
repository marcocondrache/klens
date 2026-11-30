use std::cell::OnceCell;

use async_trait::async_trait;
use bytes::Bytes;
use schemreg::{SchemaId, decode_wire_prefix};

#[derive(Debug)]
pub struct DecodedPayload {
    raw: Bytes,
    wire_schema_id: Option<i32>,
    json: Option<serde_json::Value>,
    text: OnceCell<String>,
}

impl DecodedPayload {
    pub fn raw(raw: Bytes) -> Self {
        Self {
            wire_schema_id: framed_schema_id(&raw),
            raw,
            json: None,
            text: OnceCell::new(),
        }
    }

    pub fn decoded(raw: Bytes, json: serde_json::Value) -> Self {
        Self {
            wire_schema_id: framed_schema_id(&raw),
            raw,
            json: Some(json),
            text: OnceCell::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn bytes(&self) -> &[u8] {
        &self.raw
    }

    pub fn wire_schema_id(&self) -> Option<i32> {
        self.wire_schema_id
    }

    #[cfg(test)]
    pub(crate) fn json(&self) -> Option<&serde_json::Value> {
        self.json.as_ref()
    }

    pub fn edit_json(&mut self) -> Option<&mut serde_json::Value> {
        if self.json.is_some() {
            self.text.take();
        }
        self.json.as_mut()
    }

    pub fn redact_with(&mut self, text: String) {
        self.raw = Bytes::new();
        self.json = None;
        self.text = OnceCell::from(text);
    }

    pub fn text(&self) -> &str {
        self.text.get_or_init(|| match &self.json {
            Some(json) => serde_json::to_string(json).unwrap_or_else(|_| render_raw(&self.raw)),
            None => render_raw(&self.raw),
        })
    }

    pub fn is_verbatim(&self) -> bool {
        self.json.is_none()
            && str::from_utf8(&self.raw)
                .is_ok_and(|raw| self.text.get().is_none_or(|text| text == raw))
    }

    pub fn drop_tree_if_rendered(&mut self) {
        if self.text.get().is_some() {
            self.json = None;
        }
    }

    pub fn into_text(self) -> String {
        match self.text.into_inner() {
            Some(text) => text,
            None => match &self.json {
                Some(json) => serde_json::to_string(json).unwrap_or_else(|_| render_raw(&self.raw)),
                None => render_raw(&self.raw),
            },
        }
    }
}

pub struct PayloadSlot {
    pub raw: Bytes,
    pub fallback_schema_id: Option<i32>,
    pub json: Option<serde_json::Value>,
}

impl PayloadSlot {
    pub fn new(raw: Bytes, fallback_schema_id: Option<i32>) -> Self {
        Self {
            raw,
            fallback_schema_id,
            json: None,
        }
    }

    pub fn take(self) -> DecodedPayload {
        match self.json {
            Some(json) => DecodedPayload::decoded(self.raw, json),
            None => DecodedPayload::raw(self.raw),
        }
    }
}

/// Decoding splits in two so that the I/O stays on the runtime and the CPU
/// work can move to the blocking pool.
#[async_trait]
pub trait PayloadCodec: Send + Sync {
    async fn resolve(&self, slots: &[PayloadSlot]) -> Box<dyn ResolvedCodec>;
}

pub trait ResolvedCodec: Send {
    fn decode(&self, slots: &mut [PayloadSlot]);
}

/// A v1 prefix names a 16-byte GUID rather than a numeric id, so a payload
/// can be framed — and decodable — while reporting `None` here.
fn framed_schema_id(bytes: &[u8]) -> Option<i32> {
    let (key, _) = decode_wire_prefix(bytes).ok()?;
    i32::try_from(SchemaId::as_u32(key.as_id()?)).ok()
}

pub fn needs_decode(bytes: &[u8], fallback_schema_id: Option<i32>) -> bool {
    decode_wire_prefix(bytes).is_ok() || fallback_schema_id.is_some()
}

fn render_raw(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

#[cfg(test)]
mod tests;
