use std::fmt::{self, Display, Formatter};

use regex::Regex;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer};

use super::KeyMaterial;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Obfuscation {
    /// Keys the `hash` strategy. Rotating it changes every token.
    pub secret: KeyMaterial,
    /// No topic may match two rules.
    #[serde(deserialize_with = "disjoint")]
    pub rules: Vec<Rule>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Rule {
    pub topics: Vec<TopicPattern>,
    /// Fields of a value a schema registry decoded.
    pub fields: Vec<Field>,
    pub patterns: Vec<Pattern>,
    pub key: Option<Strategy>,
    pub value: Option<Strategy>,
    /// Names of headers whose values are masked, matched in any case.
    pub headers: Vec<String>,
    /// What `fields` do to a value that never decoded.
    pub unparsed: Unparsed,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Field {
    /// Dotted, like `card.number`. An array on the way applies the rest of
    /// the path to each element.
    pub path: String,
    pub strategy: Strategy,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pattern {
    #[serde(deserialize_with = "regex")]
    pub regex: Regex,
    pub strategy: Strategy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Strategy {
    /// Shown as `***`.
    Mask,
    /// Shown as a keyed token that equal values share.
    Hash,
    Drop,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Unparsed {
    #[default]
    Mask,
    Allow,
}

/// A topic name, or a name prefix when it ends in `*`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub enum TopicPattern {
    Exact(String),
    Prefix(String),
}

impl TopicPattern {
    fn overlaps(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Exact(left), Self::Exact(right)) => left == right,
            (Self::Exact(name), Self::Prefix(prefix))
            | (Self::Prefix(prefix), Self::Exact(name)) => name.starts_with(prefix.as_str()),
            (Self::Prefix(left), Self::Prefix(right)) => {
                left.starts_with(right.as_str()) || right.starts_with(left.as_str())
            }
        }
    }
}

impl TryFrom<String> for TopicPattern {
    type Error = &'static str;

    fn try_from(pattern: String) -> Result<Self, Self::Error> {
        match pattern.strip_suffix('*') {
            Some(prefix) if !prefix.contains('*') => Ok(Self::Prefix(prefix.to_owned())),
            None if !pattern.contains('*') => Ok(Self::Exact(pattern)),
            _ => Err("'*' may only end a topic pattern"),
        }
    }
}

impl Display for TopicPattern {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Exact(name) => formatter.write_str(name),
            Self::Prefix(prefix) => write!(formatter, "{prefix}*"),
        }
    }
}

fn disjoint<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<Rule>, D::Error> {
    let rules = Vec::<Rule>::deserialize(deserializer)?;
    let mut covered: Vec<&TopicPattern> = Vec::new();
    for topic in rules.iter().flat_map(|rule| &rule.topics) {
        if let Some(other) = covered.iter().find(|other| other.overlaps(topic)) {
            return Err(D::Error::custom(format!(
                "topics '{other}' and '{topic}' overlap"
            )));
        }
        covered.push(topic);
    }
    Ok(rules)
}

fn regex<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Regex, D::Error> {
    Regex::new(&String::deserialize(deserializer)?).map_err(D::Error::custom)
}

#[cfg(test)]
mod tests;
