use std::time::Duration;

use enumset::EnumSetType;
use indexmap::IndexMap;
use openidconnect::{IssuerUrl, RedirectUrl};
use serde::{Deserialize, Serialize};
use ts_rs::TS;

use super::{Secret, duration};

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Auth {
    pub oidc: Oidc,
    #[serde(default)]
    pub session: Session,
    /// Keyed by role name. Without roles, every signed-in user may do
    /// everything; with them, a user no binding matches cannot sign in.
    pub roles: Option<IndexMap<String, Role>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Oidc {
    /// Kept as written: discovery compares it to the provider's issuer byte
    /// for byte.
    pub issuer: IssuerUrl,
    pub client_id: String,
    pub client_secret: Secret,
    /// Session cookies are `Secure` when it is https.
    pub redirect_uri: RedirectUrl,
    #[serde(default = "default_scopes")]
    pub scopes: Vec<String>,
    #[serde(default = "default_groups_claim")]
    pub groups_claim: String,
}

fn default_scopes() -> Vec<String> {
    ["openid", "email", "profile"].map(str::to_owned).to_vec()
}

fn default_groups_claim() -> String {
    "groups".to_owned()
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Session {
    /// How long a login may take at the provider.
    #[serde(deserialize_with = "duration")]
    pub login_timeout: Duration,
    /// How long a session lasts at most, even if its ID token lasts longer
    /// or a refresh token keeps renewing it.
    #[serde(deserialize_with = "duration")]
    pub max_age: Duration,
}

impl Default for Session {
    fn default() -> Self {
        Self {
            login_timeout: Duration::from_secs(10 * 60),
            max_age: Duration::from_secs(12 * 60 * 60),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Role {
    /// Granted on top of the catalog, which every role sees.
    pub privileges: Vec<Privilege>,
    pub bindings: Vec<Binding>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub groups: Vec<String>,
    /// Omitted, the binding covers every cluster.
    pub clusters: Option<Vec<String>>,
}

/// Config files name a privilege in snake case, the API in screaming snake
/// case, and messages in camel case.
#[derive(
    Debug,
    PartialOrd,
    Ord,
    Deserialize,
    Serialize,
    TS,
    EnumSetType,
    strum::Display,
    strum::IntoStaticStr,
    strum::VariantArray,
)]
#[serde(rename_all(serialize = "SCREAMING_SNAKE_CASE", deserialize = "snake_case"))]
#[ts(rename_all = "SCREAMING_SNAKE_CASE")]
#[strum(serialize_all = "camelCase")]
pub enum Privilege {
    /// Record pages and live tails.
    Records,
    TopicConfigs,
    BrokerConfigs,
    SchemaText,
    Acls,
    CreateTopics,
    DeleteTopics,
    AlterTopicConfigs,
    AddPartitions,
    DeleteRecords,
    Produce,
    ResetOffsets,
    DeleteOffsets,
    DeleteGroups,
    RegisterSchemas,
    SetCompatibility,
    DeleteSchemas,
    CreateAcls,
    DeleteAcls,
    AlterQuotas,
    SetScramCredentials,
    DeleteScramCredentials,
    AlterBrokerConfigs,
}

#[cfg(test)]
mod tests;
