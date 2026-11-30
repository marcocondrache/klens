use super::{output, typescript};

#[test]
fn generated_typescript_is_checked_in() {
    let actual = std::fs::read_to_string(output()).unwrap_or_default();

    assert_eq!(
        actual,
        typescript(),
        "frontend types are stale; run `cargo xtask types`"
    );
}
