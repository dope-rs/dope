use dope_test::setup::support::Stamp as _;

use std::num::NonZero;

use dope_core::driver::schedule::ready::node::owner::{self, Generation, Lane};

#[test]
fn distinguishes_last() {
    let before = NonZero::new(u64::MAX - 1).expect("previous generation");
    assert_ne!(
        Generation::from_route(before.epoch()),
        Generation::from_route(NonZero::<u64>::MAX.epoch())
    );
}

#[test]
fn owner_u32_bounds() {
    std::assert_matches!(Lane::try_from(u32::MAX).err(), Some(owner::Invalid));
    assert!(Lane::try_from(u32::MAX - 1).is_ok());
}
