use dope_core::driver::settings;
use dope_core::executor::Build as _;
pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use dope_core::driver::{
    receive::credit::{Take, Wake, error::Arm},
    route::{KeyTag, indices::SlotIndex, table::conn},
    schedule::ready::Readiness,
};
use dope_test::{alloc::Tracker, reclaim::Events};
use o3::base::num::Epoch;

#[test]
fn take_keeps_ready() {
    let mut reports = Events(Vec::new());
    ().run(
        settings::Config::default(),
        (),
        (),
        &mut reports,
        |_, _, core| {
            let driver = core.driver();
            let site = driver.driver_ref();
            let target = site
                .targets::<KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .dispatch();
            let ready = site.ready().make_slot(target).expect("ready slot");
            let store = site
                .scheduler()
                .try_storage(conn::Capacity::fixed::<1>())
                .expect("credit storage");
            let slot = store.get(SlotIndex::ZERO).expect("credit slot");
            let control = slot.control();
            let activity = Tracker::begin();
            let pending = slot.arm(target, ready.target()).expect("idle credit");
            assert!(pending.id().slot() == SlotIndex::ZERO);
            let held = pending.claim();
            assert!(held.id().slot() == SlotIndex::ZERO);
            drop(held);
            assert!(matches!(slot.take(), Take::Ready(Wake::Returned)));
            assert!(matches!(ready.take(), Readiness::Ready));
            assert!(matches!(ready.take(), Readiness::Idle));
            for retry in [false, true] {
                let held = control
                    .arm(target, ready.target())
                    .expect("idle credit")
                    .claim();
                ready.activate();
                if retry {
                    held.retry();
                } else {
                    drop(held);
                }
                assert!(matches!(
                    (retry, slot.take()),
                    (false, Take::Ready(Wake::Returned)) | (true, Take::Ready(Wake::Retry))
                ));
                assert!(matches!(slot.take(), Take::Idle));
                assert!(!slot.is_active());
                assert!(matches!(ready.take(), Readiness::Ready));
                assert!(matches!(ready.take(), Readiness::Idle));
            }
            let pending = control.arm(target, ready.target()).expect("idle credit");
            ready.activate();
            pending.cancel();
            assert!(matches!(slot.take(), Take::Idle));
            assert!(!slot.is_active());
            assert!(matches!(ready.take(), Readiness::Ready));
            assert!(matches!(ready.take(), Readiness::Idle));
            assert_eq!(activity.finish(), [0; 4].into());
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}

#[test]
fn revoke_keeps_ready() {
    let mut reports = Events(Vec::new());
    ().run(
        settings::Config::default(),
        (),
        (),
        &mut reports,
        |_, _, core| {
            let driver = core.driver();
            let site = driver.driver_ref();
            let target = site
                .targets::<KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .dispatch();
            let ready = site.ready().make_slot(target).expect("ready slot");
            for retry in [false, true] {
                let store = site
                    .scheduler()
                    .try_storage(conn::Capacity::fixed::<1>())
                    .expect("credit storage");
                let slot = store.get(SlotIndex::ZERO).expect("credit slot");
                let control = slot.control();
                let held = control
                    .arm(target, ready.target())
                    .expect("idle credit")
                    .claim();
                ready.activate();
                if retry {
                    held.retry();
                } else {
                    drop(held);
                }
                assert!(slot.is_active());
                assert!(!slot.is_held());
                drop(store);
                assert!(matches!(
                    control.arm(target, ready.target()),
                    Err(Arm::Stale(_))
                ));
                assert!(matches!(ready.take(), Readiness::Ready));
                assert!(matches!(ready.take(), Readiness::Idle));
            }
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}

#[test]
fn detach_keeps_ready() {
    use common::contract::credits;
    use dope_core::executor::session;
    let mut reports = Events(Vec::new());
    ().run(
        settings::Config::default(),
        (),
        (),
        &mut reports,
        |_, _, core| {
            let site = core.driver().driver_ref();
            let target = site
                .targets::<KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .dispatch();
            let ready = site.ready().make_slot(target).expect("ready slot");
            for retry in [false, true] {
                let storage = site
                    .scheduler()
                    .try_storage(conn::Capacity::fixed::<1>())
                    .expect("credit storage");
                let slot = storage.get(SlotIndex::ZERO).expect("credit slot");
                let control = slot.control();
                let held = control
                    .arm(target, ready.target())
                    .expect("idle credit")
                    .claim();
                if retry {
                    held.retry();
                } else {
                    drop(held);
                }
                assert!(slot.is_active());
                assert!(!slot.is_held());

                session::Session::run(
                    core,
                    credits::Owner {
                        storage,
                        ready: &ready,
                        target,
                    },
                    |_| (),
                )
                .expect("credit owner retirement");
                assert!(matches!(
                    control.arm(target, ready.target()),
                    Err(Arm::Stale(_))
                ));
            }
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}
