use std::borrow::Cow;

use frizbee::{CaseMatching, Config, Matcher, Pattern};

use super::tables::{BrokerInfo, GroupInfo, SubjectInfo, SubjectTable, TopicInfo, Topology};

const MAX_HITS: usize = 20;

const CHARS_PER_TYPO: usize = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchKind {
    Topic,
    Group,
    Node,
    Subject,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchHit {
    pub kind: SearchKind,
    pub id: String,
    pub label: String,
    pub detail: String,
}

enum Candidate<'a> {
    Topic(&'a str, &'a TopicInfo),
    Group(&'a str, &'a GroupInfo),
    Node(i32, &'a BrokerInfo),
    Subject(&'a str, &'a SubjectInfo),
}

impl Candidate<'_> {
    fn haystack(&self) -> Cow<'_, str> {
        match self {
            Self::Topic(name, _) | Self::Group(name, _) | Self::Subject(name, _) => {
                Cow::Borrowed(name)
            }
            Self::Node(id, broker) => Cow::Owned(format!("{id} {}", broker.host)),
        }
    }

    fn hit(&self) -> SearchHit {
        match self {
            Self::Topic(name, topic) => SearchHit {
                kind: SearchKind::Topic,
                id: name.to_string(),
                label: name.to_string(),
                detail: format!("{} partitions", topic.partitions.len()),
            },
            Self::Group(id, group) => SearchHit {
                kind: SearchKind::Group,
                id: id.to_string(),
                label: id.to_string(),
                detail: group.state.to_string(),
            },
            Self::Node(id, broker) => SearchHit {
                kind: SearchKind::Node,
                id: id.to_string(),
                label: format!("Broker {id}"),
                detail: broker.host.clone(),
            },
            Self::Subject(name, subject) => SearchHit {
                kind: SearchKind::Subject,
                id: name.to_string(),
                label: name.to_string(),
                detail: format!("{} · v{}", subject.schema_type, subject.latest_version),
            },
        }
    }
}

fn candidates<'a>(
    topology: Option<&'a Topology>,
    subjects: Option<&'a SubjectTable>,
) -> Vec<Candidate<'a>> {
    let mut candidates = Vec::new();

    if let Some(topology) = topology {
        candidates.extend(
            topology
                .topics
                .iter()
                .map(|(name, topic)| Candidate::Topic(name, topic)),
        );
        candidates.extend(
            topology
                .groups
                .iter()
                .map(|(id, group)| Candidate::Group(id, group)),
        );
        candidates.extend(
            topology
                .brokers
                .iter()
                .map(|(id, broker)| Candidate::Node(*id, broker)),
        );
    }

    if let Some(subjects) = subjects {
        candidates.extend(
            subjects
                .subjects
                .iter()
                .map(|(name, subject)| Candidate::Subject(name, subject)),
        );
    }

    candidates
}

pub fn find(
    topology: Option<&Topology>,
    subjects: Option<&SubjectTable>,
    term: &str,
) -> Vec<SearchHit> {
    let patterns: Vec<Pattern> = Pattern::parse_query(term)
        .into_iter()
        .map(|pattern| {
            let typos = pattern.needle.chars().count() / CHARS_PER_TYPO;
            pattern.max_typos(Some(u16::try_from(typos).unwrap_or(u16::MAX)))
        })
        .collect();
    if patterns.iter().all(|pattern| pattern.negated) {
        return Vec::new();
    }

    let candidates = candidates(topology, subjects);
    let haystacks: Vec<Cow<'_, str>> = candidates.iter().map(Candidate::haystack).collect();

    let config = Config::default().casing(CaseMatching::Ignore);
    Matcher::from_patterns(&patterns, &config)
        .match_list(&haystacks)
        .into_iter()
        .take(MAX_HITS)
        .map(|found| candidates[found.index as usize].hit())
        .collect()
}

#[cfg(test)]
mod tests;
