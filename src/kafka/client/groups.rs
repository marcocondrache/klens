use std::collections::HashMap;

use krafka::admin::{ConsumerGroupDescription, ConsumerGroupListing};
use krafka::error::{ErrorCode, KrafkaError};

use crate::kafka::group::{GroupSnapshot, GroupState, is_internal_group};

pub(super) const LISTED_GROUP_TYPES: [&str; 2] = ["classic", "consumer"];

pub(super) struct ListedGroup {
    id: String,
    state: Option<GroupState>,
}

impl ListedGroup {
    pub(super) fn from_krafka(listing: ConsumerGroupListing) -> Self {
        Self {
            id: listing.group_id,
            state: listing.state.as_deref().map(GroupState::parse),
        }
    }

    /// A broker below ListGroups v4 reports no state, so its groups are
    /// described to learn whether they have members.
    fn needs_description(&self) -> bool {
        self.state.is_none_or(GroupState::has_members)
    }
}

pub(super) fn snapshots_from_descriptions(
    descriptions: HashMap<String, Result<ConsumerGroupDescription, KrafkaError>>,
) -> Vec<GroupSnapshot> {
    descriptions
        .into_iter()
        .filter(|(id, _)| !is_internal_group(id))
        .filter_map(|(id, described)| match described {
            Ok(description) if description.state.eq_ignore_ascii_case("dead") => None,
            Ok(description) => Some(GroupSnapshot::from_krafka(description)),
            // Kafka 4 answers a group deleted since the listing with
            // GROUP_ID_NOT_FOUND, where older brokers describe it as Dead.
            Err(KrafkaError::Broker {
                code: ErrorCode::GroupIdNotFound,
                ..
            }) => None,
            // Any other failure says nothing about whether the group is gone.
            // An unknown state keeps it listed and refuses a delete or reset
            // until a describe succeeds.
            Err(error) => {
                tracing::warn!(
                    group = id.as_str(),
                    error = error.to_string().as_str(),
                    "group describe failed"
                );
                Some(listed_snapshot(id, GroupState::Unknown))
            }
        })
        .collect()
}

pub(super) fn split_empty_groups(
    listed: impl IntoIterator<Item = ListedGroup>,
) -> (Vec<String>, Vec<GroupSnapshot>) {
    let mut active = Vec::new();
    let mut empty = Vec::new();

    for group in listed {
        if is_internal_group(&group.id) {
            continue;
        }
        if group.needs_description() {
            active.push(group.id);
        } else {
            empty.push(listed_snapshot(group.id, GroupState::Empty));
        }
    }

    (active, empty)
}

fn listed_snapshot(id: String, state: GroupState) -> GroupSnapshot {
    GroupSnapshot {
        id,
        state,
        protocol: String::new(),
        members: Vec::new(),
        committed: Vec::new(),
    }
}

#[cfg(test)]
mod tests;
