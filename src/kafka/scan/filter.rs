use std::fmt::{Debug, Formatter};

use aho_corasick::AhoCorasick;

use crate::kafka::error::QueryError;
use crate::kafka::scan::payload::DecodedPayload;

#[derive(Debug, Clone, Copy)]
pub struct RawField<'a> {
    pub bytes: &'a [u8],
    pub framed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Pass,
    Fail,
    NeedsPayload,
}

#[derive(Clone)]
pub struct CompiledFilter {
    needle: String,
    matcher: AhoCorasick,
}

impl PartialEq for CompiledFilter {
    fn eq(&self, other: &Self) -> bool {
        self.needle == other.needle
    }
}

impl Eq for CompiledFilter {}

impl Debug for CompiledFilter {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CompiledFilter")
            .field("source", &self.needle)
            .finish_non_exhaustive()
    }
}

impl CompiledFilter {
    pub fn contains(needle: &str) -> Result<Option<Self>, QueryError> {
        let trimmed = needle.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }

        let matcher = AhoCorasick::builder()
            .ascii_case_insensitive(true)
            .build([trimmed])
            .map_err(|_| QueryError::FilterTooLong)?;
        Ok(Some(CompiledFilter {
            needle: trimmed.to_owned(),
            matcher,
        }))
    }

    fn matches_bytes(&self, bytes: &[u8]) -> bool {
        self.matcher.is_match(bytes)
    }

    pub fn on_raw(&self, key: Option<RawField<'_>>, value: Option<RawField<'_>>) -> Verdict {
        let mut pending = false;
        for field in [key, value].into_iter().flatten() {
            if field.framed {
                pending = true;
            } else if self.matches_bytes(field.bytes) {
                return Verdict::Pass;
            }
        }

        if pending {
            Verdict::NeedsPayload
        } else {
            Verdict::Fail
        }
    }

    pub fn on_payload(&self, key: Option<&DecodedPayload>, value: Option<&DecodedPayload>) -> bool {
        [key, value]
            .into_iter()
            .flatten()
            .any(|payload| self.matches_bytes(payload.text().as_bytes()))
    }
}

#[cfg(test)]
mod tests;
