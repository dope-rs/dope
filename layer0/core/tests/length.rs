use dope_core::io::fs;

#[test]
fn preserves_rejected() {
    assert!(fs::Len::try_from(i64::MIN).is_err());
}

#[test]
fn seals_valid_length() {
    let observed = fs::Len::try_from(i64::MAX);

    assert!(observed == Ok(fs::Len::fixed::<{ i64::MAX as u64 }>()));
}
