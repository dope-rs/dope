use dope_core::driver::settings;
use o3::base::num::Epoch;
use o3::depot::queue::resident::{
    self, Reject,
    handoff::{Cancel, Grant},
};

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use dope_core::driver::{
    route::{KeyTag, indices::SlotIndex},
    schedule::ready::{
        Readiness, wake,
        wake::{Drain, queue},
    },
};
use dope_test::alloc::Tracker;
use dope_test::harness::Executor;

#[test]
fn fifo_cancel_and_alloc() {
    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), _| {
            let driver = core.driver();

            let driver = driver.driver_ref();
            let targets = driver.targets::<KeyTag<0>>();
            let target_a = targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch();
            let target_b = targets
                .bind(SlotIndex::from(1_u16), Epoch::INITIAL)
                .dispatch();
            let target_c = targets
                .bind(SlotIndex::from(2_u16), Epoch::INITIAL)
                .dispatch();
            let slot_a = (driver.ready().make_slot(target_a)).expect("first ready slot");
            let slot_b = (driver.ready().make_slot(target_b)).expect("second ready slot");
            let slot_c = (driver.ready().make_slot(target_c)).expect("third ready slot");
            let registry =
                (queue::Queue::<_, u32, usize>::try_new(driver, 3, resident::Fixed::<1>))
                    .expect("handoff registry");
            let mut first = queue::Grant::new();
            let mut second = queue::Grant::new();
            let mut third = queue::Grant::new();

            Tracker::no_alloc(|| {
                assert!(matches!(
                    first.try_register::<0>(&registry, &wake::Waker::from(slot_a.target())),
                    Ok(())
                ));
                assert!(matches!(
                    second.try_register::<0>(&registry, &wake::Waker::from(slot_b.target())),
                    Ok(())
                ));
                assert!(matches!(
                    third.try_register::<0>(&registry, &wake::Waker::from(slot_c.target())),
                    Ok(())
                ));
                assert!(matches!(second.cancel(), Cancel::Wake));

                assert!(matches!(registry.offer::<0>(41), queue::Offer::Woke));
                assert!((first.take_grant()) == (Grant::Ready(41)));
                assert!(matches!(first.cancel(), Cancel::Empty));

                assert!(matches!(registry.offer::<0>(42), queue::Offer::Woke));
                assert!((third.take_grant()) == (Grant::Ready(42)));
                assert!(matches!(third.cancel(), Cancel::Empty));
            });
            assert!(registry.is_empty::<0>());

            assert!(matches!(slot_a.take(), Readiness::Ready));
            assert!(matches!(slot_b.take(), Readiness::Idle));
            assert!(matches!(slot_c.take(), Readiness::Ready));
            assert!(!driver.ready().has_ready());
        })
        .expect("native retirement");
}

#[test]
fn foreign_keeps_owner() {
    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), _| {
            let driver = core.driver();

            let driver = driver.driver_ref();
            let targets = driver.targets::<KeyTag<0>>();
            let old = targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch();
            let full = targets
                .bind(SlotIndex::from(1_u16), Epoch::INITIAL)
                .dispatch();
            let next = targets
                .bind(SlotIndex::from(2_u16), Epoch::INITIAL)
                .dispatch();
            let old_slot = (driver.ready().make_slot(old)).expect("original ready slot");
            let busy = (driver.ready().make_slot(full)).expect("occupied ready slot");
            let new_slot = (driver.ready().make_slot(next)).expect("replacement ready slot");
            let original =
                (queue::Queue::<_, u32, usize>::try_new(driver, 1, resident::Fixed::<1>))
                    .expect("original handoff registry");
            let dst = (queue::Queue::<_, u32, usize>::try_new(driver, 1, resident::Fixed::<1>))
                .expect("dst handoff registry");
            let mut wait = queue::Grant::new();
            let mut occupied = queue::Grant::new();

            assert!(matches!(
                wait.try_register::<0>(&original, &wake::Waker::from(old_slot.target())),
                Ok(())
            ));
            assert!(matches!(
                occupied.try_register::<0>(&dst, &wake::Waker::from(busy.target())),
                Ok(())
            ));
            assert!(matches!(
                wait.try_register::<0>(&dst, &wake::Waker::from(new_slot.target())),
                Err(Reject::Active { .. })
            ));
            assert!(matches!(original.offer::<0>(71), queue::Offer::Woke));
            assert!((wait.take_grant()) == (Grant::Ready(71)));
            assert!(matches!(wait.cancel(), Cancel::Empty));

            assert!(matches!(occupied.cancel(), Cancel::Wake));
            assert!(matches!(
                wait.try_register::<0>(&dst, &wake::Waker::from(new_slot.target())),
                Ok(())
            ));
            assert!(matches!(dst.offer::<0>(72), queue::Offer::Woke));
            assert!(matches!(wait.cancel(), Cancel::Grant(72)));

            assert!(matches!(old_slot.take(), Readiness::Ready));
            assert!(matches!(busy.take(), Readiness::Idle));
            assert!(matches!(new_slot.take(), Readiness::Ready));
            assert!(!driver.ready().has_ready());
        })
        .expect("native retirement");
}

#[test]
fn drain_keeps_grants() {
    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), _| {
            let (_, life, schedule) = core.split();
            let turn = schedule.begin();
            let driver = life.context();

            let driver = driver.driver_ref();
            let targets = driver.targets::<KeyTag<0>>();
            let target_a = targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch();
            let target_b = targets
                .bind(SlotIndex::from(1_u16), Epoch::INITIAL)
                .dispatch();
            let slot_a = (driver.ready().make_slot(target_a)).expect("first ready slot");
            let slot_b = (driver.ready().make_slot(target_b)).expect("second ready slot");
            let registry =
                (queue::Queue::<_, u32, usize>::try_new(driver, 2, resident::Fixed::<1>))
                    .expect("handoff registry");
            let mut first = queue::Grant::new();
            let mut second = queue::Grant::new();

            assert!(matches!(
                first.try_register::<0>(&registry, &wake::Waker::from(slot_a.target())),
                Ok(())
            ));
            assert!(matches!(
                second.try_register::<0>(&registry, &wake::Waker::from(slot_b.target())),
                Ok(())
            ));
            assert!(matches!(registry.offer::<0>(73), queue::Offer::Woke));
            registry.begin_drain();
            assert!(matches!(
                registry.offer::<0>(74),
                queue::Offer::Draining(74)
            ));
            assert!((registry.drain_one(turn.turn().app())) == (Drain::Woke));
            assert!((registry.drain_one(turn.turn().app())) == (Drain::Empty));
            assert!(matches!(first.cancel(), Cancel::Grant(73)));
            assert!(matches!(second.cancel(), Cancel::Empty));

            assert!(matches!(slot_a.take(), Readiness::Ready));
            assert!(matches!(slot_b.take(), Readiness::Ready));
            assert!(!driver.ready().has_ready());
        })
        .expect("native retirement");
}
