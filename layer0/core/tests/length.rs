use dope_core::io::fs;

#[test]
fn signed_limits() {
    assert!(fs::Len::try_from(i64::MIN).is_err());
    assert_eq!(
        fs::Len::try_from(i64::MAX),
        Ok(fs::Len::fixed::<{ i64::MAX as u64 }>())
    );
}
