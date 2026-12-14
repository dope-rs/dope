use crate::common::retry::Case;

#[test]
fn parks_peer() -> Result<(), (Case, String)> {
    Case::Scoped.run()
}
