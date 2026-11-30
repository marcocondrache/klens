use std::collections::BTreeSet;
use std::sync::Arc;

use enumset::EnumSet;
use foldhash::{HashMap, HashMapExt};
use indexmap::IndexMap;

pub use crate::config::Privilege;
use crate::config::Role;

pub type PrivilegeSet = EnumSet<Privilege>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClusterScope {
    All,
    Only(Arc<BTreeSet<String>>),
}

impl ClusterScope {
    pub fn contains(&self, cluster: &str) -> bool {
        match self {
            Self::All => true,
            Self::Only(names) => names.contains(cluster),
        }
    }

    fn from_list(clusters: Option<&[String]>) -> Self {
        match clusters {
            None => Self::All,
            Some(names) => Self::Only(Arc::new(names.iter().cloned().collect())),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Grant {
    pub role_name: Arc<str>,
    pub privileges: PrivilegeSet,
    pub scope: ClusterScope,
}

impl Grant {
    pub fn new(role_name: &str, privileges: &[Privilege], clusters: Option<&[String]>) -> Self {
        Self {
            role_name: Arc::from(role_name),
            privileges: PrivilegeSet::from_iter(privileges.iter().copied()),
            scope: ClusterScope::from_list(clusters),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EffectiveAccess {
    Unrestricted,
    Granted(Vec<Grant>),
}

impl EffectiveAccess {
    pub fn privileges_for(&self, cluster: &str) -> Option<PrivilegeSet> {
        match self {
            Self::Unrestricted => Some(PrivilegeSet::all()),
            Self::Granted(grants) => grants
                .iter()
                .filter(|grant| grant.scope.contains(cluster))
                .map(|grant| grant.privileges)
                .reduce(|held, granted| held | granted),
        }
    }

    pub fn cluster<'a>(&'a self, name: &'a str) -> Result<ClusterAccess<'a>, AccessError> {
        match self.privileges_for(name) {
            Some(privileges) => Ok(ClusterAccess {
                cluster: name,
                privileges,
                grants: match self {
                    Self::Unrestricted => &[],
                    Self::Granted(grants) => grants,
                },
            }),
            None => Err(AccessError::UnknownCluster(name.to_owned())),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AccessError {
    #[error("unknown cluster '{0}'")]
    UnknownCluster(String),
    #[error("'{privilege}' is not permitted on cluster '{cluster}'")]
    Forbidden {
        cluster: String,
        privilege: Privilege,
    },
    #[error("cluster '{0}' is read-only")]
    ReadOnlyCluster(String),
}

impl AccessError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::UnknownCluster(_) => "UNKNOWN_CLUSTER",
            Self::Forbidden { .. } => "FORBIDDEN",
            Self::ReadOnlyCluster(_) => "READ_ONLY_CLUSTER",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct ClusterAccess<'a> {
    cluster: &'a str,
    privileges: PrivilegeSet,
    grants: &'a [Grant],
}

impl<'a> ClusterAccess<'a> {
    pub fn cluster(&self) -> &'a str {
        self.cluster
    }

    pub fn role_names(&self) -> Vec<&'a str> {
        let mut names: Vec<&'a str> = self
            .grants
            .iter()
            .filter(|grant| grant.scope.contains(self.cluster))
            .map(|grant| grant.role_name.as_ref())
            .collect();
        names.sort_unstable();
        names.dedup();
        names
    }

    pub fn allows(&self, privilege: Privilege) -> bool {
        self.privileges.contains(privilege)
    }

    pub fn privileges(&self) -> Vec<Privilege> {
        self.privileges.iter().collect()
    }

    fn check(&self, privilege: Privilege) -> Result<(), AccessError> {
        if self.allows(privilege) {
            Ok(())
        } else {
            Err(AccessError::Forbidden {
                cluster: self.cluster.to_owned(),
                privilege,
            })
        }
    }
}

macro_rules! capability {
    ($(#[$meta:meta])* $token:ident, $method:ident, $privilege:expr) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug)]
        pub struct $token(());

        impl ClusterAccess<'_> {
            pub fn $method(&self) -> Result<$token, AccessError> {
                self.check($privilege).map(|()| $token(()))
            }
        }
    };
}

capability!(RecordsCap, records, Privilege::Records);
capability!(TopicConfigsCap, topic_configs, Privilege::TopicConfigs);
capability!(BrokerConfigsCap, broker_configs, Privilege::BrokerConfigs);
capability!(SchemaTextCap, schema_text, Privilege::SchemaText);
capability!(AclsCap, acls, Privilege::Acls);
capability!(CreateTopicsCap, create_topics, Privilege::CreateTopics);
capability!(DeleteTopicsCap, delete_topics, Privilege::DeleteTopics);
capability!(
    AlterTopicConfigsCap,
    alter_topic_configs,
    Privilege::AlterTopicConfigs
);
capability!(AddPartitionsCap, add_partitions, Privilege::AddPartitions);
capability!(DeleteRecordsCap, delete_records, Privilege::DeleteRecords);
capability!(ProduceCap, produce, Privilege::Produce);
capability!(ResetOffsetsCap, reset_offsets, Privilege::ResetOffsets);
capability!(DeleteOffsetsCap, delete_offsets, Privilege::DeleteOffsets);
capability!(DeleteGroupsCap, delete_groups, Privilege::DeleteGroups);
capability!(
    RegisterSchemasCap,
    register_schemas,
    Privilege::RegisterSchemas
);
capability!(
    SetCompatibilityCap,
    set_compatibility,
    Privilege::SetCompatibility
);
capability!(DeleteSchemasCap, delete_schemas, Privilege::DeleteSchemas);
capability!(CreateAclsCap, create_acls, Privilege::CreateAcls);
capability!(DeleteAclsCap, delete_acls, Privilege::DeleteAcls);
capability!(AlterQuotasCap, alter_quotas, Privilege::AlterQuotas);
capability!(
    SetScramCredentialsCap,
    set_scram_credentials,
    Privilege::SetScramCredentials
);
capability!(
    DeleteScramCredentialsCap,
    delete_scram_credentials,
    Privilege::DeleteScramCredentials
);
capability!(
    AlterBrokerConfigsCap,
    alter_broker_configs,
    Privilege::AlterBrokerConfigs
);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Identity<'a> {
    pub groups: &'a [String],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoleTable {
    grants: Vec<Grant>,
    by_group: HashMap<String, Vec<usize>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AccessPolicy {
    Open,
    Bound(RoleTable),
}

impl AccessPolicy {
    pub fn from_roles(roles: Option<&IndexMap<String, Role>>) -> Self {
        match roles {
            None => Self::Open,
            Some(roles) => Self::Bound(RoleTable::compile(roles)),
        }
    }

    pub fn admit(&self, identity: &Identity<'_>) -> Option<EffectiveAccess> {
        match self {
            Self::Open => Some(EffectiveAccess::Unrestricted),
            Self::Bound(table) => table.resolve(identity.groups).map(EffectiveAccess::Granted),
        }
    }
}

impl RoleTable {
    fn compile(roles: &IndexMap<String, Role>) -> Self {
        let mut grants = Vec::new();
        let mut by_group: HashMap<String, Vec<usize>> = HashMap::new();

        for (name, role) in roles {
            let role_name: Arc<str> = Arc::from(name.as_str());
            let privileges = PrivilegeSet::from_iter(role.privileges.iter().copied());

            for binding in &role.bindings {
                for group in &binding.groups {
                    by_group
                        .entry(group.clone())
                        .or_default()
                        .push(grants.len());
                }
                grants.push(Grant {
                    role_name: Arc::clone(&role_name),
                    privileges,
                    scope: ClusterScope::from_list(binding.clusters.as_deref()),
                });
            }
        }

        Self { grants, by_group }
    }

    fn resolve(&self, groups: &[String]) -> Option<Vec<Grant>> {
        let matched: BTreeSet<usize> = groups
            .iter()
            .filter_map(|group| self.by_group.get(group.as_str()))
            .flatten()
            .copied()
            .collect();

        let grants: Vec<Grant> = matched
            .into_iter()
            .map(|index| self.grants[index].clone())
            .collect();

        (!grants.is_empty()).then_some(grants)
    }
}

pub fn groups_from_json(value: &serde_json::Value, claim: &str) -> Vec<String> {
    match value.get(claim) {
        Some(serde_json::Value::String(name)) if !name.is_empty() => vec![name.clone()],
        Some(serde_json::Value::Array(items)) => items
            .iter()
            .filter_map(|item| item.as_str())
            .filter(|name| !name.is_empty())
            .map(ToOwned::to_owned)
            .collect(),
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod tests;
