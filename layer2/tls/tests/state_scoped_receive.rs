pub mod common;

use common::retry::Case;

#[test]
fn staging_parks_sibling() -> Result<(), (Case, String)> {
    Case::Scoped.run()
}
