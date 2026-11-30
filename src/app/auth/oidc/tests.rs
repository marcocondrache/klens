use super::*;

#[test]
fn claims_hold_until_the_id_token_or_the_deadline_ends() {
    assert_eq!(claims_end(200, 300, 100).unwrap(), 200);
    assert_eq!(claims_end(400, 300, 100).unwrap(), 300);

    assert!(matches!(claims_end(100, 300, 100), Err(OidcError::Expired)));
    assert!(matches!(claims_end(400, 100, 100), Err(OidcError::Expired)));
}

#[test]
fn groups_from_id_token_reads_the_payload_claim() {
    let payload = base64::Engine::encode(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD,
        br#"{"groups":["ops","platform"]}"#,
    );
    let token = format!("header.{payload}.sig");
    assert_eq!(
        groups_from_id_token(&token, "groups").unwrap(),
        ["ops", "platform"]
    );
}
