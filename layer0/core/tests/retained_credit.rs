pub mod common;

use common::contract::credits;
use dope_core::{
    driver::{
        receive::credit::{Held, Slot, Take, Wake, error::Arm},
        route::{KeyTag, indices::SlotIndex, table::conn},
        schedule::ready::{self, Readiness},
        settings,
    },
    executor::session,
};
use dope_test::{alloc::Tracker, harness::Executor};
use o3::base::num::Epoch;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

fn release(held: Held<'_, KeyTag<0>>, retry: bool) {
    if retry {
        held.retry();
    }
}

fn take_once(ready: &ready::Slot<'_, KeyTag<0>>) {
    assert!(matches!(ready.take(), Readiness::Ready));
    assert!(matches!(ready.take(), Readiness::Idle));
}

#[test]
fn credit_readiness() {
    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), _| {
            let site = core.driver().driver_ref();
            let target = site
                .targets::<KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .dispatch();
            let capacity = conn::Capacity::fixed::<1>();
            let schedule = site.scheduler();
            let ready = site.ready().make_slot(target).expect("ready slot");
            let store = schedule.try_storage(capacity).expect("credit storage");
            let slot = Slot::get(&store, SlotIndex::ZERO).expect("credit slot");
            let control = slot.control();
            let activity = Tracker::begin();
            let pending = slot.arm(target, ready.target()).expect("idle credit");
            assert_eq!(pending.id().slot(), SlotIndex::ZERO);
            let held = pending.claim();
            assert_eq!(held.id().slot(), SlotIndex::ZERO);
            drop(held);
            assert!(matches!(slot.take(), Take::Ready(Wake::Returned)));
            take_once(&ready);
            for (retry, wake) in [(false, Wake::Returned), (true, Wake::Retry)] {
                let held = control
                    .arm(target, ready.target())
                    .expect("idle credit")
                    .claim();
                ready.activate();
                release(held, retry);
                assert!(matches!(slot.take(), Take::Ready(reason) if reason == wake));
                assert!(matches!(slot.take(), Take::Idle));
                assert!(!slot.is_active());
                take_once(&ready);
            }
            let pending = control.arm(target, ready.target()).expect("idle credit");
            ready.activate();
            pending.cancel();
            assert!(matches!(slot.take(), Take::Idle));
            assert!(!slot.is_active());
            take_once(&ready);
            assert_eq!(activity.finish(), [0; 4].into());
            drop(store);

            for detach in [false, true] {
                for retry in [false, true] {
                    let storage = schedule.try_storage(capacity).expect("credit storage");
                    let slot = Slot::get(&storage, SlotIndex::ZERO).expect("credit slot");
                    let control = slot.control();
                    let held = control
                        .arm(target, ready.target())
                        .expect("idle credit")
                        .claim();
                    if !detach {
                        ready.activate();
                    }
                    release(held, retry);
                    assert!(slot.is_active());
                    assert!(!slot.is_held());
                    if detach {
                        let owner = credits::Owner {
                            storage,
                            ready: &ready,
                            target,
                        };
                        session::PROPAGATE
                            .run(core, owner, (), |_| ())
                            .expect("credit owner retirement");
                    } else {
                        drop(storage);
                        take_once(&ready);
                    }
                    assert!(matches!(
                        control.arm(target, ready.target()),
                        Err(Arm::Stale(_))
                    ));
                }
            }
            drop(ready);
            let store = schedule.try_storage(capacity).expect("credit storage");
            let slot = Slot::get(&store, SlotIndex::ZERO).expect("credit slot");
            for (retry, wake) in [(false, Wake::StaleReturned), (true, Wake::StaleRetry)] {
                let ready = site.ready().make_slot(target).expect("first slot");
                let held = slot
                    .arm(target, ready.target())
                    .expect("idle credit")
                    .claim();
                drop(ready);
                let next = site.ready().make_slot(target).expect("replacement");
                release(held, retry);
                assert!(matches!(slot.take(), Take::Ready(reason) if reason == wake));
                assert!(matches!(next.take(), Readiness::Idle));
            }
        })
        .expect("native retirement");
}
