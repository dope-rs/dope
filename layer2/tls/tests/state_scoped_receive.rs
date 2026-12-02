pub mod common;

use common::retry::Case;

#[test]
fn staging_parks_sibling() {
    let result = Case::Scoped.run();
    assert!(result.is_ok());
}
