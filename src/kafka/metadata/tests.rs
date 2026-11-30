use super::*;

#[test]
fn a_topic_name_is_checked_against_kafkas_rule() {
    assert_eq!(validate_topic_name("orders.v2_eu-1"), Ok(()));
    assert_eq!(validate_topic_name(""), Err(InvalidTopicName::Empty));
    assert_eq!(validate_topic_name(&"a".repeat(MAX_TOPIC_NAME_LEN)), Ok(()));
    assert_eq!(
        validate_topic_name(&"a".repeat(MAX_TOPIC_NAME_LEN + 1)),
        Err(InvalidTopicName::TooLong(MAX_TOPIC_NAME_LEN + 1))
    );
    assert_eq!(
        validate_topic_name("orders/eu"),
        Err(InvalidTopicName::IllegalCharacter('/'))
    );
    assert_eq!(
        validate_topic_name("örders"),
        Err(InvalidTopicName::IllegalCharacter('ö'))
    );
}
