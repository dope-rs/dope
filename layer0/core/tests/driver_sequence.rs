use std::{collections::HashSet, num::NonZero};

use dope_core::driver::{Binding, schedule::ready::task::owner};
use dope_test::reclaim::Events;

pub mod common;
use common::rt::{Runtime, finish};

#[test]
fn interleaves_issuance() {
    let mut events = Events(Vec::new());
    Runtime::quic::<2, 8>().with_scope(
        |scope| {
            let driver = scope.context().driver_ref();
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
        &mut events,
        finish,
    );
    let events = events.0;
    assert!(events.is_empty(), "unexpected reclamation: {events:?}");
}
