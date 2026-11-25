pub mod common;

use common::wire::contract::Case;
use dope_test::alloc::Tracker;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn plan_keeps_owners() {
    assert_eq!(Case::Vectored.run(), b"abcdef");
}

#[test]
fn local_consumption_returns_owners() {
    assert!(Case::Consumed.run().is_empty());
}
