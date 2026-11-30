use super::*;
use crate::testing::{yaml, yaml_err};

#[test]
fn a_block_without_bind_stops_the_load() {
    assert_eq!(
        yaml_err::<Mcp>("{}"),
        r#"missing configuration field "value.bind""#
    );
}

#[test]
fn a_block_with_only_bind_serves_every_read_on_every_cluster() {
    let mcp: Mcp = yaml("bind: 0.0.0.0:8090");

    assert_eq!(mcp.privileges, READS);
    assert_eq!(mcp.clusters, None);
    assert!(!mcp.writes());
}

#[test]
fn reads_privileges_and_clusters() {
    let some: Mcp = yaml("{bind: 0.0.0.0:8090, privileges: [records], clusters: [dev, staging]}");
    let none: Mcp = yaml("{bind: 0.0.0.0:8090, privileges: [], clusters: []}");

    assert_eq!(some.privileges, [Privilege::Records]);
    assert_eq!(
        some.clusters.as_deref(),
        Some(&["dev".into(), "staging".into()][..])
    );
    assert!(none.privileges.is_empty());
    assert_eq!(none.clusters.as_deref(), Some(&[][..]));
}

#[test]
fn reads_the_three_write_privileges_beside_the_reads() {
    let mcp: Mcp = yaml(
        "{bind: 0.0.0.0:8090, privileges: [topic_configs, create_topics, produce, register_schemas]}",
    );

    assert_eq!(
        mcp.privileges,
        [
            Privilege::TopicConfigs,
            Privilege::CreateTopics,
            Privilege::Produce,
            Privilege::RegisterSchemas
        ]
    );
    assert!(mcp.writes());
    assert!(!mcp.reads_private_text());
}

#[test]
fn any_other_write_privilege_stops_the_load() {
    for privilege in [
        "delete_topics",
        "set_scram_credentials",
        "set_compatibility",
    ] {
        let error = yaml_err::<Mcp>(&format!(
            "{{bind: 0.0.0.0:8090, privileges: [produce, {privilege}]}}"
        ));

        assert_eq!(
            error,
            "MCP tools use only records, topic_configs, broker_configs, schema_text, acls, \
                 create_topics, produce, and register_schemas, so privileges may name no other for key \
                 `privileges`",
            "{privilege}"
        );
    }
}

#[test]
fn records_and_schema_text_are_the_private_text() {
    for (privileges, private) in [
        ("[records]", true),
        ("[schema_text]", true),
        ("[topic_configs, broker_configs, acls, produce]", false),
    ] {
        let mcp: Mcp = yaml(&format!("{{bind: 0.0.0.0:8090, privileges: {privileges}}}"));

        assert_eq!(mcp.reads_private_text(), private, "{privileges}");
    }
}
