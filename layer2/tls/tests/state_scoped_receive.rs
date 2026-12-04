pub mod common;

use common::retry::Case;

#[test]
fn staging_parks_sibling() {
    assert!(Case::Scoped.run().is_ok());
}
