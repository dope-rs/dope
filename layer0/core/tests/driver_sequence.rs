use dope_core::driver::settings;
use std::{
    collections::HashSet,
    hash::{BuildHasherDefault, DefaultHasher},
    num::NonZero,
};

use dope_core::driver::{Binding, schedule::ready::node::owner};
use dope_test::harness::Executor;

pub mod common;
use dope_test::setup::profile;

#[test]
fn interleaves_issuance() {
    Executor(
        (),
        settings::Config::for_profile::<profile::Datagram<2, 8>>(),
    )
    .try_clean(|core, _: &mut (), _| {
        let driver = core.driver().driver_ref();
        let binding = Binding::new(driver.timer(), owner::Capacity::new(NonZero::<u32>::MIN));
        let mut issued =
            HashSet::with_capacity_and_hasher(33, BuildHasherDefault::<DefaultHasher>::new());
        for _ in 0..3 {
            assert!(issued.insert(driver.try_next_id().expect("singleton")));
            let first = binding.sequence();
            assert!(issued.insert(driver.try_next_id().expect("singleton")));
            let second = binding.sequence();
            for _ in 0..3 {
                assert!(issued.insert(first.try_next().expect("first block")));
                assert!(issued.insert(driver.try_next_id().expect("singleton")));
                assert!(issued.insert(second.try_next().expect("second block")));
            }
        }
    })
    .expect("native retirement");
}
