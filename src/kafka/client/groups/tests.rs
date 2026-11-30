use super::*;

fn listed(id: &str, state: Option<GroupState>) -> ListedGroup {
    ListedGroup {
        id: id.to_owned(),
        state,
    }
}

#[test]
fn groups_listed_without_members_are_empty_and_the_rest_are_described() {
    let (active, empty) = split_empty_groups([
        listed("orders", Some(GroupState::Stable)),
        listed("audit", Some(GroupState::Empty)),
        listed("billing", Some(GroupState::PreparingRebalance)),
        listed("retired", Some(GroupState::Dead)),
    ]);

    assert_eq!(active, ["orders", "billing"]);
    assert_eq!(
        empty,
        [
            listed_snapshot("audit".to_owned(), GroupState::Empty),
            listed_snapshot("retired".to_owned(), GroupState::Empty)
        ]
    );
    assert_eq!(empty[0].state, GroupState::Empty);
    assert!(empty[0].protocol.is_empty());
}

#[test]
fn a_group_listed_without_a_state_is_described() {
    let (active, empty) = split_empty_groups([listed("orders", None)]);

    assert_eq!(active, ["orders"]);
    assert!(empty.is_empty());
}

#[test]
fn internal_groups_are_neither_described_nor_listed_as_empty() {
    let (active, empty) = split_empty_groups([
        listed("klens.internal.idle", Some(GroupState::Empty)),
        listed("klens.internal.live", Some(GroupState::Stable)),
        listed("orders", Some(GroupState::Empty)),
    ]);

    assert!(active.is_empty());
    assert_eq!(
        empty,
        [listed_snapshot("orders".to_owned(), GroupState::Empty)]
    );
}

#[test]
fn a_group_that_fails_to_describe_stays_listed_unless_the_broker_says_it_is_gone() {
    let described = HashMap::from([
        (
            "orders".to_owned(),
            Err(KrafkaError::broker(
                ErrorCode::CoordinatorNotAvailable,
                "coordinator moving",
            )),
        ),
        (
            "audit".to_owned(),
            Err(KrafkaError::broker(ErrorCode::GroupIdNotFound, "deleted")),
        ),
    ]);

    let snapshots = snapshots_from_descriptions(described);

    assert_eq!(
        snapshots,
        [listed_snapshot("orders".to_owned(), GroupState::Unknown)]
    );
}
