use super::*;

#[test]
fn state_parses_broker_spellings() {
    assert_eq!(GroupState::parse("Stable"), GroupState::Stable);
    assert_eq!(
        GroupState::parse("PreparingRebalance"),
        GroupState::PreparingRebalance
    );
    assert_eq!(GroupState::parse("Empty"), GroupState::Empty);
    assert_eq!(GroupState::parse("Assigning"), GroupState::Assigning);
    assert_eq!(GroupState::parse("Reconciling"), GroupState::Reconciling);
    assert_eq!(GroupState::parse("Dead"), GroupState::Dead);
}

#[test]
fn a_state_klens_does_not_know_keeps_the_group_held() {
    let state = GroupState::parse("NotReady");

    assert_eq!(state, GroupState::Unknown);
    assert!(state.has_members());
}
