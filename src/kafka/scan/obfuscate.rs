use std::borrow::Cow;
use std::fmt::Write as _;
use std::sync::Arc;

use bytes::Bytes;
use foldhash::{HashMap, HashMapExt};
use hmac::{Hmac, KeyInit, Mac};
use krafka::Headers;
use regex::{Captures, Regex};
use sha2::Sha256;

use crate::config::obfuscation::{Obfuscation, Strategy, TopicPattern, Unparsed};

use super::payload::DecodedPayload;

const MASK: &str = "***";

const TOKEN_PREFIX: &str = "kx:";

const TOKEN_BYTES: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Field {
    Key,
    Value,
}

#[derive(Debug)]
pub struct ObfuscationPolicy {
    exact: HashMap<Box<str>, Arc<TopicObfuscator>>,
    prefixes: Vec<(Box<str>, Arc<TopicObfuscator>)>,
}

impl ObfuscationPolicy {
    pub fn compile(config: &Obfuscation) -> Self {
        let hasher = KeyedHasher::new(config.secret.as_bytes());
        let strategy = |strategy: Strategy| CompiledStrategy::compile(strategy, &hasher);
        let mut exact: HashMap<Box<str>, Arc<TopicObfuscator>> = HashMap::new();
        let mut prefixes: Vec<(Box<str>, Arc<TopicObfuscator>)> = Vec::new();

        for rule in &config.rules {
            let obfuscator = Arc::new(TopicObfuscator {
                fields: rule
                    .fields
                    .iter()
                    .map(|field| CompiledField {
                        path: field.path.split('.').map(Box::from).collect(),
                        strategy: strategy(field.strategy),
                    })
                    .collect(),
                patterns: rule
                    .patterns
                    .iter()
                    .map(|pattern| CompiledPattern {
                        regex: pattern.regex.clone(),
                        strategy: strategy(pattern.strategy),
                    })
                    .collect(),
                key: rule.key.map(strategy),
                value: rule.value.map(strategy),
                headers: rule
                    .headers
                    .iter()
                    .map(|header| header.as_str().into())
                    .collect(),
                unparsed: rule.unparsed,
            });

            for topic in &rule.topics {
                match topic {
                    TopicPattern::Exact(name) => {
                        exact.insert(name.as_str().into(), Arc::clone(&obfuscator));
                    }
                    TopicPattern::Prefix(prefix) => {
                        prefixes.push((prefix.as_str().into(), Arc::clone(&obfuscator)));
                    }
                }
            }
        }

        Self { exact, prefixes }
    }

    pub fn for_topic(&self, topic: &str) -> Option<Arc<TopicObfuscator>> {
        if let Some(obfuscator) = self.exact.get(topic) {
            return Some(Arc::clone(obfuscator));
        }

        self.prefixes
            .iter()
            .find(|(prefix, _)| topic.starts_with(prefix.as_ref()))
            .map(|(_, obfuscator)| Arc::clone(obfuscator))
    }
}

#[derive(Debug)]
pub struct TopicObfuscator {
    fields: Vec<CompiledField>,
    patterns: Vec<CompiledPattern>,
    key: Option<CompiledStrategy>,
    value: Option<CompiledStrategy>,
    headers: Vec<Box<str>>,
    unparsed: Unparsed,
}

impl TopicObfuscator {
    pub fn hides_payload(&self) -> bool {
        !self.fields.is_empty()
            || !self.patterns.is_empty()
            || self.key.is_some()
            || self.value.is_some()
    }

    pub fn obfuscate_headers(&self, headers: &mut Headers) {
        if self.headers.is_empty() && self.patterns.is_empty() {
            return;
        }

        *headers = headers
            .iter()
            .map(|(name, value)| (name.to_owned(), self.obfuscate_header(name, value)))
            .collect();
    }

    fn obfuscate_header(&self, name: &str, value: Option<&Bytes>) -> Option<Bytes> {
        if self.masks_header(name) {
            return Some(Bytes::from_static(MASK.as_bytes()));
        }

        value.map(|bytes| self.rewrite_header(bytes).unwrap_or_else(|| bytes.clone()))
    }

    /// Kafka header names are case-sensitive bytes, but producers disagree on
    /// case, and a rule that missed `X-User-Id` would leak it.
    fn masks_header(&self, name: &str) -> bool {
        self.headers
            .iter()
            .any(|masked| masked.eq_ignore_ascii_case(name))
    }

    fn rewrite_header(&self, value: &[u8]) -> Option<Bytes> {
        if self.patterns.is_empty() {
            return None;
        }

        match self.rewrite_text(&String::from_utf8_lossy(value)) {
            Cow::Owned(rewritten) => Some(Bytes::from(rewritten)),
            Cow::Borrowed(_) => None,
        }
    }

    pub fn apply(&self, field: Field, slot: &mut Option<DecodedPayload>) {
        let whole = match field {
            Field::Key => self.key.as_ref(),
            Field::Value => self.value.as_ref(),
        };

        if matches!(whole, Some(CompiledStrategy::Drop)) {
            *slot = None;
            return;
        }

        let Some(payload) = slot.as_mut() else {
            return;
        };

        if let Some(json) = payload.edit_json() {
            for rule in &self.fields {
                rule.apply(json);
            }
        } else if self.masks_undecoded(field) {
            payload.redact_with(MASK.to_owned());
        }

        match whole {
            Some(CompiledStrategy::Mask) => payload.redact_with(MASK.to_owned()),
            Some(CompiledStrategy::Hash(hasher)) => {
                let token = hasher.token(payload.text());
                payload.redact_with(token);
            }
            Some(CompiledStrategy::Drop) => {}
            None => self.rewrite_matches(payload),
        }
    }

    fn masks_undecoded(&self, field: Field) -> bool {
        field == Field::Value && !self.fields.is_empty() && self.unparsed == Unparsed::Mask
    }

    fn rewrite_matches(&self, payload: &mut DecodedPayload) {
        if self.patterns.is_empty() {
            return;
        }

        if let Cow::Owned(text) = self.rewrite_text(payload.text()) {
            payload.redact_with(text);
        }
    }

    fn rewrite_text<'a>(&self, text: &'a str) -> Cow<'a, str> {
        let mut text = Cow::Borrowed(text);
        for pattern in &self.patterns {
            if let Cow::Owned(rewritten) = pattern.apply(text.as_ref()) {
                text = Cow::Owned(rewritten);
            }
        }
        text
    }
}

#[derive(Debug)]
enum CompiledStrategy {
    Mask,
    Hash(KeyedHasher),
    Drop,
}

impl CompiledStrategy {
    fn compile(strategy: Strategy, hasher: &KeyedHasher) -> Self {
        match strategy {
            Strategy::Mask => Self::Mask,
            Strategy::Hash => Self::Hash(hasher.clone()),
            Strategy::Drop => Self::Drop,
        }
    }
}

#[derive(Debug)]
struct CompiledField {
    path: Box<[Box<str>]>,
    strategy: CompiledStrategy,
}

impl CompiledField {
    fn apply(&self, json: &mut serde_json::Value) {
        walk(json, &self.path, &self.strategy);
    }
}

#[derive(Debug)]
struct CompiledPattern {
    regex: Regex,
    strategy: CompiledStrategy,
}

impl CompiledPattern {
    fn apply<'a>(&self, text: &'a str) -> Cow<'a, str> {
        match &self.strategy {
            CompiledStrategy::Mask => replace_literal(&self.regex, text, MASK),
            CompiledStrategy::Drop => replace_literal(&self.regex, text, ""),
            CompiledStrategy::Hash(hasher) => self
                .regex
                .replace_all(text, |captures: &Captures<'_>| hasher.token(&captures[0])),
        }
    }
}

fn replace_literal<'a>(regex: &Regex, text: &'a str, replacement: &'static str) -> Cow<'a, str> {
    regex.replace_all(text, regex::NoExpand(replacement))
}

fn walk(value: &mut serde_json::Value, path: &[Box<str>], strategy: &CompiledStrategy) {
    let Some((head, rest)) = path.split_first() else {
        return;
    };

    match value {
        serde_json::Value::Array(items) => {
            for item in items {
                walk(item, path, strategy);
            }
        }
        serde_json::Value::Object(fields) if rest.is_empty() => match strategy {
            CompiledStrategy::Drop => {
                fields.remove(head.as_ref());
            }
            CompiledStrategy::Mask => {
                if let Some(found) = fields.get_mut(head.as_ref()) {
                    *found = serde_json::Value::String(MASK.to_owned());
                }
            }
            CompiledStrategy::Hash(hasher) => {
                if let Some(found) = fields.get_mut(head.as_ref()) {
                    *found = serde_json::Value::String(hasher.token(&leaf_text(found)));
                }
            }
        },
        serde_json::Value::Object(fields) => {
            if let Some(found) = fields.get_mut(head.as_ref()) {
                walk(found, rest, strategy);
            }
        }
        _ => {}
    }
}

fn leaf_text(value: &serde_json::Value) -> Cow<'_, str> {
    match value {
        serde_json::Value::String(text) => Cow::Borrowed(text),
        other => Cow::Owned(other.to_string()),
    }
}

#[derive(Clone)]
pub struct KeyedHasher {
    mac: Hmac<Sha256>,
}

impl std::fmt::Debug for KeyedHasher {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("KeyedHasher")
            .finish_non_exhaustive()
    }
}

impl KeyedHasher {
    pub fn new(secret: &[u8]) -> Self {
        Self {
            mac: Hmac::<Sha256>::new_from_slice(secret).expect("hmac accepts any key length"),
        }
    }

    pub fn token(&self, value: &str) -> String {
        let mut mac = self.mac.clone();
        mac.update(value.as_bytes());
        let tag = mac.finalize().into_bytes();

        let mut token = String::with_capacity(TOKEN_PREFIX.len() + TOKEN_BYTES * 2);
        token.push_str(TOKEN_PREFIX);
        for byte in &tag[..TOKEN_BYTES] {
            let _ = write!(token, "{byte:02x}");
        }
        token
    }
}

#[cfg(test)]
mod tests;
