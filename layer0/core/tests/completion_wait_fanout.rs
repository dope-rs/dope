pub mod common;

use o3::base::num::Epoch;
use dope_core::driver::{
    route::{KeyTag, indices::SlotIndex},
    schedule::ready::{
        Readiness, wake,
        wake::{Drain, fanout},
    },
};

use dope_test::reclaim::Events;

use crate::common::rt::{Runtime, finish};

#[test]
fn reuse_is_bounded() {
    let mut reports = Events(Vec::new());

    Runtime::throughput().with_turn(
        |turn, driver| {
            let driver = driver.driver_ref();
            let targets = driver.targets::<KeyTag<0>>();
            let target_a = targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch();
            let target_b = targets
                .bind(SlotIndex::from(1_u16), Epoch::INITIAL)
                .dispatch();
            let slot_a = (driver.ready().make_slot(target_a)).expect("first ready slot");
            let slot_b = (driver.ready().make_slot(target_b)).expect("second ready slot");

            let registry = (fanout::Set::try_new(driver, 2)).expect("fanout registry");
            let mut first = fanout::Registration::new();
            let mut second = fanout::Registration::new();
            let mut overflow = fanout::Registration::new();

            assert!(matches!(
                registry.try_register(&mut first, &wake::Waker::from(slot_a.target())),
                Ok(())
            ));
            assert!(matches!(
                registry.try_register(&mut second, &wake::Waker::from(slot_b.target())),
                Ok(())
            ));
            assert!((registry.drain_one(turn.turn().app())) == (Drain::Empty));

            registry.publish();
            assert!((registry.drain_one(turn.turn().app())) == (Drain::Woke));
            second.clear();
            assert!((registry.drain_one(turn.turn().app())) == (Drain::Empty));

            assert!(matches!(slot_a.take(), Readiness::Ready));
            assert!(matches!(slot_b.take(), Readiness::Idle));
            assert!(!driver.ready().has_ready());

            assert!(matches!(
                registry.try_register(&mut first, &wake::Waker::from(slot_a.target())),
                Ok(())
            ));
            assert!(matches!(
                registry.try_register(&mut overflow, &wake::Waker::from(slot_b.target())),
                Ok(())
            ));
            registry.publish();
            assert!((registry.drain_one(turn.turn().app())) == (Drain::Woke));
            assert!((registry.drain_one(turn.turn().app())) == (Drain::Woke));
            assert!((registry.drain_one(turn.turn().app())) == (Drain::Empty));

            assert!(matches!(slot_a.take(), Readiness::Ready));
            assert!(matches!(slot_b.take(), Readiness::Ready));
            assert!(!driver.ready().has_ready());
        },
        &mut reports,
        finish,
    );
    let reports = reports.0;
    assert!(
        reports.is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}
