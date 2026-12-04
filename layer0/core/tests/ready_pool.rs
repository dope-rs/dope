use dope_core::driver::settings;
use dope_core::executor::Build as _;
pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use dope_core::driver::{
    route::{KeyTag, indices::SlotIndex},
    schedule,
    schedule::ready::{Readiness, wake, wake::store},
};
use dope_test::{alloc::Tracker, reclaim::Events};
use o3::base::num::Epoch;

#[test]
fn reuses_ready_pool() {
    let mut reports = Events(Vec::new());
    ().run(
        settings::Config::default(),
        (),
        (),
        &mut reports,
        |_, _, core| {
            let driver = core.driver().driver_ref();
            let target = driver
                .targets::<KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .dispatch();

            let ((), usage) = Tracker::usage(|| {
                for cycle in 0..4 {
                    for step in 0..schedule::LIMIT {
                        let slot = (driver.ready().make_slot(target))
                            .expect("recycled dynamic ready slot");
                        slot.activate();
                        let index = cycle * schedule::LIMIT + step;
                        assert!(
                            matches!(slot.take(), Readiness::Ready),
                            "ready slot was not drained at iteration {index}",
                        );
                    }
                }
            });
            assert_eq!(usage, (0, 0));
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}

#[test]
fn wakes_after_vacancy() {
    let mut reports = Events(Vec::new());

    ().run(
        settings::Config::default(),
        (),
        (),
        &mut reports,
        |_, _, core| {
            let driver = core.driver().driver_ref();
            let target = driver
                .targets::<KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .dispatch();
            let ready = (driver.ready().make_slot(target))
                .expect("dynamic ready slot must remain available");
            let ((), usage) = Tracker::usage(|| {
                let wakes = store::Store::new(driver);
                let entry = store::Entry::empty();
                wakes.set(&entry, wake::Waker::from(ready.target()));
                wakes.wake_once(&entry);
                wakes.wake_once(&entry);
            });
            assert_eq!(usage, (0, 0));
            assert!(matches!(ready.take(), Readiness::Ready));
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}

#[test]
fn ignores_retired_wake() {
    let mut reports = Events(Vec::new());

    ().run(
        settings::Config::default(),
        (),
        (),
        &mut reports,
        |_, _, core| {
            let driver = core.driver().driver_ref();
            let target = driver
                .targets::<KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .dispatch();
            let stale = {
                let first = (driver.ready().make_slot(target))
                    .expect("first ready slot must remain available");
                first.target().key()
            };
            let next =
                (driver.ready().make_slot(target)).expect("released ready slot must be reusable");
            let ((), usage) = Tracker::usage(|| {
                stale.wake(driver);
                assert!(matches!(next.take(), Readiness::Idle));
                next.target().key().wake(driver);
                assert!(matches!(next.take(), Readiness::Ready));
            });
            assert_eq!(usage, (0, 0));
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}
