use std::fmt::{self, Display, Formatter};

use krafka::admin::{
    AclBinding, AclFilter, AclOperation as WireOperation, AclPatternType as WirePattern,
    AclPermissionType as WirePermission, AclResourceType as WireResource,
};
use krafka::error::{ErrorCode, KrafkaError};
use tracing::warn;

use crate::kafka::error::KafkaError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Acl {
    pub resource_type: AclResourceType,
    pub resource_name: String,
    pub pattern_type: AclPatternType,
    pub principal: String,
    pub host: String,
    pub operation: AclOperation,
    pub permission: AclPermission,
}

impl Display for Acl {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{:?} {} from {} to {:?} {:?} {:?} {}",
            self.permission,
            self.principal,
            self.host,
            self.operation,
            self.pattern_type,
            self.resource_type,
            self.resource_name,
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AclResourceType {
    Topic,
    Group,
    Cluster,
    TransactionalId,
    DelegationToken,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AclPatternType {
    Literal,
    Prefixed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AclOperation {
    All,
    Read,
    Write,
    Create,
    Delete,
    Alter,
    Describe,
    ClusterAction,
    DescribeConfigs,
    AlterConfigs,
    IdempotentWrite,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AclPermission {
    Allow,
    Deny,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AclListing {
    Enabled(Vec<Acl>),
    Disabled,
    Denied,
}

impl AclListing {
    pub fn contains(&self, acl: &Acl) -> bool {
        matches!(self, Self::Enabled(rows) if rows.contains(acl))
    }

    pub fn from_admin_result(
        cluster: &str,
        result: Result<Vec<AclBinding>, KrafkaError>,
    ) -> Result<Self, KafkaError> {
        match result {
            Err(error) => Self::from_krafka_error(error),
            Ok(bindings) => Ok(Self::from_describe(cluster, bindings)),
        }
    }

    fn from_krafka_error(error: KrafkaError) -> Result<Self, KafkaError> {
        match error {
            KrafkaError::Broker {
                code: ErrorCode::SecurityDisabled,
                ..
            } => Ok(Self::Disabled),
            KrafkaError::Broker {
                code: ErrorCode::ClusterAuthorizationFailed,
                ..
            } => Ok(Self::Denied),
            other => Err(KafkaError::from(other)),
        }
    }

    fn from_describe(cluster: &str, bindings: Vec<AclBinding>) -> Self {
        let rows = bindings
            .into_iter()
            .filter_map(|binding| match Acl::try_from(binding) {
                Ok(acl) => Some(acl),
                Err(sentinel) => {
                    warn!(cluster, field = sentinel.field, "dropping sentinel ACL row");
                    None
                }
            })
            .collect();
        Self::Enabled(rows)
    }
}

impl TryFrom<AclBinding> for Acl {
    type Error = SentinelAcl;

    fn try_from(binding: AclBinding) -> Result<Self, SentinelAcl> {
        Ok(Self {
            resource_type: AclResourceType::try_from(binding.resource_type)?,
            resource_name: binding.resource_name,
            pattern_type: AclPatternType::try_from(binding.pattern_type)?,
            principal: binding.principal,
            host: binding.host,
            operation: AclOperation::try_from(binding.operation)?,
            permission: AclPermission::try_from(binding.permission_type)?,
        })
    }
}

impl TryFrom<WireResource> for AclResourceType {
    type Error = SentinelAcl;

    fn try_from(value: WireResource) -> Result<Self, Self::Error> {
        match value {
            WireResource::Topic => Ok(Self::Topic),
            WireResource::Group => Ok(Self::Group),
            WireResource::Cluster => Ok(Self::Cluster),
            WireResource::TransactionalId => Ok(Self::TransactionalId),
            WireResource::DelegationToken => Ok(Self::DelegationToken),
            _ => Err(SentinelAcl {
                field: "resource_type",
            }),
        }
    }
}

impl TryFrom<WirePattern> for AclPatternType {
    type Error = SentinelAcl;

    fn try_from(value: WirePattern) -> Result<Self, Self::Error> {
        match value {
            WirePattern::Literal => Ok(Self::Literal),
            WirePattern::Prefixed => Ok(Self::Prefixed),
            _ => Err(SentinelAcl {
                field: "pattern_type",
            }),
        }
    }
}

impl TryFrom<WireOperation> for AclOperation {
    type Error = SentinelAcl;

    fn try_from(value: WireOperation) -> Result<Self, Self::Error> {
        match value {
            WireOperation::All => Ok(Self::All),
            WireOperation::Read => Ok(Self::Read),
            WireOperation::Write => Ok(Self::Write),
            WireOperation::Create => Ok(Self::Create),
            WireOperation::Delete => Ok(Self::Delete),
            WireOperation::Alter => Ok(Self::Alter),
            WireOperation::Describe => Ok(Self::Describe),
            WireOperation::ClusterAction => Ok(Self::ClusterAction),
            WireOperation::DescribeConfigs => Ok(Self::DescribeConfigs),
            WireOperation::AlterConfigs => Ok(Self::AlterConfigs),
            WireOperation::IdempotentWrite => Ok(Self::IdempotentWrite),
            _ => Err(SentinelAcl { field: "operation" }),
        }
    }
}

impl TryFrom<WirePermission> for AclPermission {
    type Error = SentinelAcl;

    fn try_from(value: WirePermission) -> Result<Self, Self::Error> {
        match value {
            WirePermission::Allow => Ok(Self::Allow),
            WirePermission::Deny => Ok(Self::Deny),
            _ => Err(SentinelAcl {
                field: "permission",
            }),
        }
    }
}

impl From<AclResourceType> for WireResource {
    fn from(value: AclResourceType) -> Self {
        match value {
            AclResourceType::Topic => Self::Topic,
            AclResourceType::Group => Self::Group,
            AclResourceType::Cluster => Self::Cluster,
            AclResourceType::TransactionalId => Self::TransactionalId,
            AclResourceType::DelegationToken => Self::DelegationToken,
        }
    }
}

impl From<AclPatternType> for WirePattern {
    fn from(value: AclPatternType) -> Self {
        match value {
            AclPatternType::Literal => Self::Literal,
            AclPatternType::Prefixed => Self::Prefixed,
        }
    }
}

impl From<AclOperation> for WireOperation {
    fn from(value: AclOperation) -> Self {
        match value {
            AclOperation::All => Self::All,
            AclOperation::Read => Self::Read,
            AclOperation::Write => Self::Write,
            AclOperation::Create => Self::Create,
            AclOperation::Delete => Self::Delete,
            AclOperation::Alter => Self::Alter,
            AclOperation::Describe => Self::Describe,
            AclOperation::ClusterAction => Self::ClusterAction,
            AclOperation::DescribeConfigs => Self::DescribeConfigs,
            AclOperation::AlterConfigs => Self::AlterConfigs,
            AclOperation::IdempotentWrite => Self::IdempotentWrite,
        }
    }
}

impl From<AclPermission> for WirePermission {
    fn from(value: AclPermission) -> Self {
        match value {
            AclPermission::Allow => Self::Allow,
            AclPermission::Deny => Self::Deny,
        }
    }
}

impl Acl {
    pub(crate) fn to_krafka(&self) -> AclBinding {
        AclBinding::new(
            self.resource_type.into(),
            self.resource_name.as_str(),
            self.principal.as_str(),
            self.host.as_str(),
            self.operation.into(),
            self.permission.into(),
        )
        .with_pattern_type(self.pattern_type.into())
    }

    pub(crate) fn to_krafka_filter(&self) -> AclFilter {
        AclFilter::for_resource(self.resource_type.into(), self.resource_name.as_str())
            .pattern_type(self.pattern_type.into())
            .principal(self.principal.as_str())
            .host(self.host.as_str())
            .operation(self.operation.into())
            .permission_type(self.permission.into())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SentinelAcl {
    pub field: &'static str,
}

#[cfg(test)]
mod tests;
