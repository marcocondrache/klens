use super::*;

fn stored_binding() -> AclBinding {
    AclBinding {
        resource_type: WireResource::Topic,
        resource_name: "orders.created".into(),
        pattern_type: WirePattern::Literal,
        principal: "User:alice".into(),
        host: "*".into(),
        operation: WireOperation::Read,
        permission_type: WirePermission::Allow,
    }
}

fn stored_acl() -> Acl {
    Acl {
        resource_type: AclResourceType::Topic,
        resource_name: "orders.created".into(),
        pattern_type: AclPatternType::Literal,
        principal: "User:alice".into(),
        host: "*".into(),
        operation: AclOperation::Read,
        permission: AclPermission::Allow,
    }
}

#[test]
fn try_from_maps_every_stored_resource_type() {
    let cases = [
        (WireResource::Topic, AclResourceType::Topic),
        (WireResource::Group, AclResourceType::Group),
        (WireResource::Cluster, AclResourceType::Cluster),
        (
            WireResource::TransactionalId,
            AclResourceType::TransactionalId,
        ),
        (
            WireResource::DelegationToken,
            AclResourceType::DelegationToken,
        ),
    ];
    for (wire, expected) in cases {
        let mut binding = stored_binding();
        binding.resource_type = wire;
        assert_eq!(Acl::try_from(binding).unwrap().resource_type, expected);
    }
}

#[test]
fn try_from_maps_every_stored_pattern_operation_and_permission() {
    for (wire, expected) in [
        (WirePattern::Literal, AclPatternType::Literal),
        (WirePattern::Prefixed, AclPatternType::Prefixed),
    ] {
        let mut binding = stored_binding();
        binding.pattern_type = wire;
        assert_eq!(Acl::try_from(binding).unwrap().pattern_type, expected);
    }

    let operations = [
        (WireOperation::All, AclOperation::All),
        (WireOperation::Read, AclOperation::Read),
        (WireOperation::Write, AclOperation::Write),
        (WireOperation::Create, AclOperation::Create),
        (WireOperation::Delete, AclOperation::Delete),
        (WireOperation::Alter, AclOperation::Alter),
        (WireOperation::Describe, AclOperation::Describe),
        (WireOperation::ClusterAction, AclOperation::ClusterAction),
        (
            WireOperation::DescribeConfigs,
            AclOperation::DescribeConfigs,
        ),
        (WireOperation::AlterConfigs, AclOperation::AlterConfigs),
        (
            WireOperation::IdempotentWrite,
            AclOperation::IdempotentWrite,
        ),
    ];
    for (wire, expected) in operations {
        let mut binding = stored_binding();
        binding.operation = wire;
        assert_eq!(Acl::try_from(binding).unwrap().operation, expected);
    }

    for (wire, expected) in [
        (WirePermission::Allow, AclPermission::Allow),
        (WirePermission::Deny, AclPermission::Deny),
    ] {
        let mut binding = stored_binding();
        binding.permission_type = wire;
        assert_eq!(Acl::try_from(binding).unwrap().permission, expected);
    }
}

#[test]
fn try_from_rejects_sentinels_in_every_enum_position() {
    type Mutate = fn(&mut AclBinding);
    let cases: [(Mutate, &str); 9] = [
        (
            |binding| binding.resource_type = WireResource::Any,
            "resource_type",
        ),
        (
            |binding| binding.resource_type = WireResource::Unknown,
            "resource_type",
        ),
        (
            |binding| binding.pattern_type = WirePattern::Any,
            "pattern_type",
        ),
        (
            |binding| binding.pattern_type = WirePattern::Match,
            "pattern_type",
        ),
        (
            |binding| binding.pattern_type = WirePattern::Unknown,
            "pattern_type",
        ),
        (
            |binding| binding.operation = WireOperation::Any,
            "operation",
        ),
        (
            |binding| binding.operation = WireOperation::Unknown,
            "operation",
        ),
        (
            |binding| binding.permission_type = WirePermission::Any,
            "permission",
        ),
        (
            |binding| binding.permission_type = WirePermission::Unknown,
            "permission",
        ),
    ];
    for (mutate, field) in cases {
        let mut binding = stored_binding();
        mutate(&mut binding);
        assert_eq!(Acl::try_from(binding).unwrap_err().field, field);
    }
}

#[test]
fn broker_security_disabled_is_a_disabled_listing() {
    let listing = AclListing::from_admin_result(
        "local",
        Err(KrafkaError::Broker {
            code: ErrorCode::SecurityDisabled,
            message: "Security features are disabled.".into(),
        }),
    )
    .unwrap();
    assert_eq!(listing, AclListing::Disabled);
}

#[test]
fn other_broker_errors_stay_client_errors() {
    let error = AclListing::from_admin_result(
        "local",
        Err(KrafkaError::Broker {
            code: ErrorCode::TopicAuthorizationFailed,
            message: "not authorized".into(),
        }),
    )
    .unwrap_err();
    assert!(matches!(error, KafkaError::Krafka(_)));
    assert_eq!(error.code(), "CLIENT");
}

#[test]
fn a_denied_describe_is_a_denied_listing() {
    let listing = AclListing::from_admin_result(
        "local",
        Err(KrafkaError::Broker {
            code: ErrorCode::ClusterAuthorizationFailed,
            message: "Cluster authorization failed.".into(),
        }),
    )
    .unwrap();
    assert_eq!(listing, AclListing::Denied);
}

#[test]
fn good_bindings_become_an_enabled_listing() {
    let listing = AclListing::from_describe("local", vec![stored_binding()]);
    assert_eq!(listing, AclListing::Enabled(vec![stored_acl()]));
}

#[test]
fn sentinel_rows_are_dropped_from_an_otherwise_good_list() {
    let mut unknown = stored_binding();
    unknown.operation = WireOperation::Unknown;
    let listing = AclListing::from_describe("local", vec![stored_binding(), unknown]);
    assert_eq!(listing, AclListing::Enabled(vec![stored_acl()]));
}

fn group_acl() -> Acl {
    Acl {
        resource_type: AclResourceType::Group,
        resource_name: "order-processor".into(),
        principal: "User:bob".into(),
        host: "10.0.0.1".into(),
        operation: AclOperation::Describe,
        permission: AclPermission::Deny,
        ..stored_acl()
    }
}

#[test]
fn a_literal_acl_reaches_kafka_as_literal_and_matches_only_itself() {
    let binding = stored_acl().to_krafka();
    assert_eq!(binding.pattern_type.to_i8(), 3, "Kafka's LITERAL");
    assert_eq!(Acl::try_from(binding), Ok(stored_acl()));

    let filter = group_acl().to_krafka_filter();
    assert_eq!(filter.pattern_type.to_i8(), 3, "Kafka's LITERAL");
    assert_eq!(filter.resource_type, WireResource::Group);
    assert_eq!(filter.resource_name.as_deref(), Some("order-processor"));
    assert_eq!(filter.principal.as_deref(), Some("User:bob"));
    assert_eq!(filter.host.as_deref(), Some("10.0.0.1"));
    assert_eq!(filter.operation, WireOperation::Describe);
    assert_eq!(filter.permission_type, WirePermission::Deny);
}

#[test]
fn a_prefixed_acl_reaches_kafka_as_prefixed() {
    let prefixed = Acl {
        pattern_type: AclPatternType::Prefixed,
        ..stored_acl()
    };

    let binding = prefixed.to_krafka();
    assert_eq!(binding.pattern_type.to_i8(), 4, "Kafka's PREFIXED");
    assert_eq!(Acl::try_from(binding), Ok(prefixed.clone()));

    let filter = prefixed.to_krafka_filter();
    assert_eq!(filter.pattern_type.to_i8(), 4, "Kafka's PREFIXED");
}

#[test]
fn every_binding_field_survives_the_trip_to_the_wire() {
    let resources = [
        AclResourceType::Topic,
        AclResourceType::Group,
        AclResourceType::Cluster,
        AclResourceType::TransactionalId,
        AclResourceType::DelegationToken,
    ];
    for resource in resources {
        assert_eq!(
            AclResourceType::try_from(WireResource::from(resource)),
            Ok(resource)
        );
    }
    let operations = [
        AclOperation::All,
        AclOperation::Read,
        AclOperation::Write,
        AclOperation::Create,
        AclOperation::Delete,
        AclOperation::Alter,
        AclOperation::Describe,
        AclOperation::ClusterAction,
        AclOperation::DescribeConfigs,
        AclOperation::AlterConfigs,
        AclOperation::IdempotentWrite,
    ];
    for operation in operations {
        assert_eq!(
            AclOperation::try_from(WireOperation::from(operation)),
            Ok(operation)
        );
    }
    for permission in [AclPermission::Allow, AclPermission::Deny] {
        assert_eq!(
            AclPermission::try_from(WirePermission::from(permission)),
            Ok(permission)
        );
    }
}

#[test]
fn a_binding_reads_as_who_may_do_what_to_which_resource() {
    assert_eq!(
        group_acl().to_string(),
        "Deny User:bob from 10.0.0.1 to Describe Literal Group order-processor"
    );
}

#[test]
fn only_an_enabled_listing_contains_a_binding() {
    let listing = AclListing::Enabled(vec![stored_acl()]);

    assert!(listing.contains(&stored_acl()));
    assert!(!listing.contains(&group_acl()));
    assert!(!AclListing::Disabled.contains(&stored_acl()));
}
