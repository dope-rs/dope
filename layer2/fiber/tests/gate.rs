pub mod stand;

#[test]
fn alone() {
    use crate::stand::{ZERO, turn};
    use dope_fiber::Lease;
    turn(ZERO, |_| {
        use std::thread::spawn;
        assert!(Lease::take().is_none());
        assert!(spawn(|| Lease::take().is_some()).join().expect("worker"));
    });
    assert!(Lease::take().is_some());
}

#[test]
fn sizes() {
    use dope_fiber::Gate;
    assert_eq!(size_of::<Gate>(), 0);
}
