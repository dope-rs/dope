use dope_core::driver::settings;
pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use dope_core::driver::{
    receive::credit::{Take, Wake, error::Arm},
    route::{KeyTag, indices::SlotIndex, table::conn},
    schedule::ready::Readiness,
};
use dope_test::alloc::Tracker;
use dope_test::harness::Executor;
use o3::base::num::Epoch;

#[test]
fn take_keeps_ready() {
    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), _| {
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
        })
        .expect("native retirement");
}

#[test]
fn revoke_keeps_ready() {
    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), _| {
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
        })
        .expect("native retirement");
}

#[test]
fn detach_keeps_ready() {
    use common::contract::credits;
    use dope_core::executor::session;
    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), _| {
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

                session::PROPAGATE
                    .run(
                        core,
                        credits::Owner {
                            storage,
                            ready: &ready,
                            target,
                        },
                        (),
                        |_| (),
                    )
                    .expect("credit owner retirement");
                assert!(matches!(
                    control.arm(target, ready.target()),
                    Err(Arm::Stale(_))
                ));
            }
        })
        .expect("native retirement");
}
