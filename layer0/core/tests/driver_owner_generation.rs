use dope_test::setup::support::Stamp as _;
pub mod common;

use std::num::NonZero;

use dope_core::driver::schedule::ready::node::owner::{self, Generation, Lane};
use o3::base::num::Epoch;

#[test]
fn distinguishes_last() {
    let before = NonZero::new(u64::MAX - 1).expect("previous generation");
    let [_, previous, terminal] = [Epoch::INITIAL, before.epoch(), NonZero::<u64>::MAX.epoch()]
        .map(|epoch| {
            let value = Generation::from_route(epoch);
            assert_eq!(value.nonzero(), epoch.get());
            value
        });
    assert!(previous != terminal);
}

#[test]
fn owner_u32_bounds() {
    std::assert_matches!(Lane::try_from(u32::MAX).err(), Some(owner::Invalid));
    assert!(Lane::try_from(u32::MAX - 1).is_ok());
    let Some(count) = NonZero::<usize>::MIN.checked_add(u32::MAX as usize) else {
        return;
    };
    assert!(matches!(
        owner::Capacity::try_from(count),
        Err(owner::Overflow { .. })
    ));
}
