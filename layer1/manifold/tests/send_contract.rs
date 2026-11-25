pub mod common;

use common::wire::contract::Case;
use dope_test::alloc::Tracker;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn send_paths_no_alloc() {
    assert_eq!(Case::Buffered.run(), b"retained");
}
