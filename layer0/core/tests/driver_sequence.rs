use dope_core::driver::settings;
use dope_core::executor::Build as _;
use std::{collections::HashSet, num::NonZero};

use dope_core::driver::{Binding, schedule::ready::task::owner};
use dope_test::reclaim::Events;

pub mod common;
use common::rt::profile;

#[test]
fn interleaves_issuance() {
    let mut events = Events(Vec::new());
    ().run(
        settings::Config::for_profile::<profile::Datagram<2, 8>>(),
        (),
        (),
        &mut events,
        |_, _, core| {
            let driver = core.driver().driver_ref();
            let binding = Binding::new(driver.timer(), owner::Capacity::new(NonZero::<u32>::MIN));
            let mut issued = HashSet::new();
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
        },
        |native| native.expect("native retirement"),
    );
    events.assert_empty();
}
