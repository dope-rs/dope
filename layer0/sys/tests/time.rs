#[test]
fn units() {
    use dope_sys::time::{Nanos, Unix};
    let at = Unix::<Nanos>::new(1_999_000_000);
    assert_eq!((at.to_secs().get(), at.to_millis().get()), (1, 1_999));
}
