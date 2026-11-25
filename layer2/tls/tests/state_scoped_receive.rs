pub mod common;

#[test]
fn staged_head_parks_provided_sibling() -> Result<(), Vec<common::native::Error>> {
    common::retry::run(common::retry::Case::Scoped)
}
