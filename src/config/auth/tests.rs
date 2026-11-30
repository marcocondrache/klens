use secrecy::ExposeSecret;

use super::*;
use crate::testing::yaml;

const OIDC: &str = "
oidc:
  issuer: https://idp.example.com
  client_id: klens
  client_secret: {value: oidc-secret}
  redirect_uri: https://klens.example.com/api/auth/callback
";

fn auth(extra: &str) -> Auth {
    yaml(&format!("{OIDC}{extra}"))
}

#[test]
fn an_oidc_block_is_all_it_takes() {
    let auth = auth("");

    assert_eq!(auth.oidc.issuer.as_str(), "https://idp.example.com");
    assert_eq!(auth.oidc.client_id, "klens");
    assert_eq!(auth.oidc.client_secret.expose_secret(), "oidc-secret");
    assert_eq!(
        auth.oidc.redirect_uri.as_str(),
        "https://klens.example.com/api/auth/callback"
    );
    assert_eq!(auth.oidc.scopes, ["openid", "email", "profile"]);
    assert_eq!(auth.oidc.groups_claim, "groups");
    assert_eq!(auth.session.login_timeout, Duration::from_secs(600));
    assert_eq!(auth.session.max_age, Duration::from_secs(43_200));
    assert!(auth.roles.is_none());
}

#[test]
fn reads_the_session_and_oidc_overrides() {
    let auth = auth(
        "  scopes: [openid, groups]
  groups_claim: roles
session:
  login_timeout: 5m
  max_age: 1h
",
    );

    assert_eq!(auth.oidc.scopes, ["openid", "groups"]);
    assert_eq!(auth.oidc.groups_claim, "roles");
    assert_eq!(auth.session.login_timeout, Duration::from_secs(300));
    assert_eq!(auth.session.max_age, Duration::from_secs(3_600));
}

#[test]
fn reads_roles_in_file_order() {
    let auth = auth(
        "roles:
  viewer:
    privileges: []
    bindings: [{groups: [everyone]}]
  operator:
    privileges: [records, topic_configs, broker_configs, schema_text, acls]
    bindings:
      - groups: [ops, sre]
        clusters: [staging]
",
    );
    let roles = auth.roles.unwrap();

    assert_eq!(roles.keys().collect::<Vec<_>>(), ["viewer", "operator"]);
    assert!(roles["viewer"].privileges.is_empty());
    assert_eq!(roles["viewer"].bindings[0].groups, ["everyone"]);
    assert!(roles["viewer"].bindings[0].clusters.is_none());
    assert_eq!(
        roles["operator"].privileges,
        [
            Privilege::Records,
            Privilege::TopicConfigs,
            Privilege::BrokerConfigs,
            Privilege::SchemaText,
            Privilege::Acls
        ]
    );
    assert_eq!(roles["operator"].bindings[0].groups, ["ops", "sre"]);
    assert_eq!(
        roles["operator"].bindings[0].clusters.as_deref(),
        Some(&["staging".to_owned()][..])
    );
}
