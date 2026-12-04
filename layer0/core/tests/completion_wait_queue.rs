use std::num::NonZero;

use dope_core::driver::settings;
use dope_core::executor::Build as _;
use o3::base::num::Epoch;
use o3::{
    depot,
    depot::queue::resident::{self, fifo::Scope},
};

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use dope_core::driver::{
    route::{KeyTag, indices::SlotIndex},
    schedule::ready::{Readiness, wake, wake::queue},
};
use dope_test::{alloc::Tracker, reclaim::Events};

use crate::common::wake::{ONE_LANE, THREE_LANES, TWO_LANES};

#[test]
fn scoped_index_wakes() {
    let mut reports = Events(Vec::new());
    ().run(
settings::Config::default(),
(),
(),
&mut reports,
|_, _, core| {
let driver = core.driver();

            let driver = driver.driver_ref();
            let target = driver.targets::<KeyTag<0>>()
                .bind(SlotIndex::from(0_u16), Epoch::INITIAL)
                .dispatch();
            let slot = driver.ready().make_slot(target).expect("ready slot");
            queue::Queue::try_with(driver, 1, TWO_LANES, (), |_, queue| {
                let index = queue.try_index(1).expect("second lane");
                assert!(matches!(queue.try_index(2), Err(resident::Bounds { index: 2, len }) if len.get() == 2));
                let mut entry = queue::Registration::<Scope<'_>>::new();
                entry.try_register(&queue, index, &wake::Waker::from(slot.target()))
                    .expect("scoped registration");
                assert!(matches!(queue.wake_one(index), wake::Once::Woke));
                assert!(matches!(slot.take(), Readiness::Ready));
                assert!(!driver.ready().has_ready());
            }).expect("scoped queue");

},
|native| native.expect("native retirement"),
);
    reports.assert_empty();
}

#[test]
fn cancel_wakes_successor() {
    let mut reports = Events(Vec::new());
    ().run(
        settings::Config::default(),
        (),
        (),
        &mut reports,
        |_, _, core| {
            let driver = core.driver();

            let driver = driver.driver_ref();
            let targets = driver.targets::<KeyTag<0>>();
            let target_a = targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch();
            let target_b = targets
                .bind(SlotIndex::from(1_u16), Epoch::INITIAL)
                .dispatch();
            let ready_a = driver
                .ready()
                .make_slot(target_a)
                .expect("first ready slot");
            let ready_b = driver
                .ready()
                .make_slot(target_b)
                .expect("second ready slot");
            queue::Queue::try_with(driver, 2, TWO_LANES, (), |_, queue| {
                let lane = queue.try_index(1).expect("second lane");
                let mut first = queue::Registration::<Scope<'_>>::new();
                let mut second = queue::Registration::<Scope<'_>>::new();
                first
                    .try_register(&queue, lane, &wake::Waker::from(ready_a.target()))
                    .expect("first registration");
                second
                    .try_register(&queue, lane, &wake::Waker::from(ready_b.target()))
                    .expect("second registration");
                assert!(matches!(queue.wake_one(lane), wake::Once::Woke));
                assert!(matches!(ready_a.take(), Readiness::Ready));
                assert!(matches!(ready_b.take(), Readiness::Idle));
                assert!(matches!(queue.cancel(&mut first), wake::Once::Woke));
                assert!(matches!(ready_b.take(), Readiness::Ready));
                assert!(matches!(queue.cancel(&mut first), wake::Once::Empty));
                assert!(matches!(queue.cancel(&mut second), wake::Once::Empty));
                assert!(!driver.ready().has_ready());
            })
            .expect("scoped queue");
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}

#[test]
fn lanes_keep_fifo() {
    let mut reports = Events(Vec::new());

    ().run(
        settings::Config::default(),
        (),
        (),
        &mut reports,
        |_, _, core| {
            let driver = core.driver();

            let driver = driver.driver_ref();
            let targets = driver.targets::<KeyTag<0>>();
            let ready = [0_u16, 1, 2].map(|index| {
                let target = targets
                    .bind(SlotIndex::from(index), Epoch::INITIAL)
                    .dispatch();
                let slot = (driver.ready().make_slot(target)).expect("ready slot");
                (target, slot)
            });
            let registry = (queue::Queue::try_new(driver, 3, TWO_LANES)).expect("queue registry");
            let mut first = queue::Registration::<NonZero<usize>>::new();
            let mut second = queue::Registration::<NonZero<usize>>::new();
            let mut peer = queue::Registration::<NonZero<usize>>::new();
            assert!(matches!(
                first.try_keep(
                    // SAFETY: this exact queue was constructed with TWO_LANES.
                    unsafe { depot::raw::Proof::new((&registry, 1)) },
                    &wake::Waker::from(ready[0].1.target()),
                ),
                Ok(())
            ));
            assert!(matches!(
                second.try_register(&registry, 1, &wake::Waker::from(ready[1].1.target())),
                Ok(())
            ));
            assert!(matches!(
                peer.try_register(&registry, 0, &wake::Waker::from(ready[2].1.target())),
                Ok(())
            ));

            assert!(matches!(registry.wake_first(), wake::Once::Woke));
            assert!(matches!(ready[2].1.take(), Readiness::Ready));
            assert!(!driver.ready().has_ready());
            assert!(matches!(registry.wake_first(), wake::Once::Empty));

            for index in [0, 1] {
                // SAFETY: the original queue retains its immutable TWO_LANES extent.
                let lane = unsafe { depot::raw::Proof::new((&registry, 1)) };
                assert!(matches!(
                    queue::Queue::<NonZero<usize>>::wake_one(lane),
                    wake::Once::Woke
                ));
                assert!(matches!(ready[index].1.take(), Readiness::Ready));
                assert!(!driver.ready().has_ready());
            }
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}

#[test]
fn next_is_round_robin() {
    let mut reports = Events(Vec::new());

    ().run(
        settings::Config::default(),
        (),
        (),
        &mut reports,
        |_, _, core| {
            let driver = core.driver();

            let driver = driver.driver_ref();
            let targets = driver.targets::<KeyTag<0>>();
            let bound = [0_u16, 1, 2].map(|index| {
                let target = targets
                    .bind(SlotIndex::from(index), Epoch::INITIAL)
                    .dispatch();
                let slot = (driver.ready().make_slot(target)).expect("ready slot");
                (target, slot)
            });

            let registry = (queue::Queue::try_new(driver, 3, THREE_LANES)).expect("queue registry");
            let mut first = queue::Registration::<NonZero<usize>>::new();
            let mut second = queue::Registration::<NonZero<usize>>::new();
            let mut peer = queue::Registration::<NonZero<usize>>::new();
            assert!(matches!(
                first.try_register(&registry, 2, &wake::Waker::from(bound[0].1.target())),
                Ok(())
            ));
            assert!(matches!(
                second.try_register(&registry, 2, &wake::Waker::from(bound[1].1.target())),
                Ok(())
            ));
            assert!(matches!(
                peer.try_register(&registry, 0, &wake::Waker::from(bound[2].1.target())),
                Ok(())
            ));

            let ((), alloc) = Tracker::usage(|| {
                assert!(registry.has_waiters());
                for index in [0, 2, 1] {
                    assert!(matches!(registry.wake_next(), wake::Once::Woke));
                    assert!(matches!(bound[index].1.take(), Readiness::Ready));
                    assert!(!driver.ready().has_ready());
                }
                assert!(matches!(registry.wake_next(), wake::Once::Empty));
                assert!(!registry.has_waiters());
            });
            assert_eq!(alloc, (0, 0));
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}

#[test]
fn wake_reserves_rearm() {
    let mut reports = Events(Vec::new());

    ().run(
        settings::Config::default(),
        (),
        (),
        &mut reports,
        |_, _, core| {
            let driver = core.driver();

            let driver = driver.driver_ref();
            let targets = driver.targets::<KeyTag<0>>();
            let target_a = targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch();
            let target_b = targets
                .bind(SlotIndex::from(1_u16), Epoch::INITIAL)
                .dispatch();
            let slot_a = (driver.ready().make_slot(target_a)).expect("first ready slot");
            let slot_b = (driver.ready().make_slot(target_b)).expect("second ready slot");
            let registry = (queue::Queue::try_new(driver, 1, TWO_LANES)).expect("queue registry");
            let mut wait = queue::Registration::<NonZero<usize>>::new();
            let mut overflow = queue::Registration::<NonZero<usize>>::new();

            assert!(matches!(
                wait.try_register(&registry, 0, &wake::Waker::from(slot_a.target())),
                Ok(())
            ));
            let ((), alloc) = Tracker::usage(|| {
                assert!(matches!(
                    wait.try_register(&registry, 1, &wake::Waker::from(slot_a.target())),
                    Ok(())
                ));
                assert!(matches!(registry.try_wake_one(0), Ok(wake::Once::Empty)));
                assert!(matches!(registry.try_wake_one(1), Ok(wake::Once::Woke)));
            });
            assert_eq!(alloc, (0, 0));
            assert!(wait.is_active());
            assert!(matches!(
                overflow.try_register(&registry, 0, &wake::Waker::from(slot_b.target())),
                Err(queue::Error::Full { .. })
            ));

            assert!(matches!(slot_a.take(), Readiness::Ready));
            assert!(!driver.ready().has_ready());

            assert!(matches!(
                wait.try_register(&registry, 1, &wake::Waker::from(slot_b.target())),
                Ok(())
            ));
            assert!(matches!(registry.try_wake_one(1), Ok(wake::Once::Woke)));
            assert!(matches!(slot_b.take(), Readiness::Ready));
            assert!(!driver.ready().has_ready());

            wait.clear();
            assert!(matches!(
                overflow.try_register(&registry, 0, &wake::Waker::from(slot_a.target())),
                Ok(())
            ));
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}

#[test]
fn failed_move_keeps_owner() {
    let mut reports = Events(Vec::new());

    ().run(
        settings::Config::default(),
        (),
        (),
        &mut reports,
        |_, _, core| {
            let driver = core.driver();

            let driver = driver.driver_ref();
            let targets = driver.targets::<KeyTag<0>>();
            let target_a = targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch();
            let full = targets
                .bind(SlotIndex::from(1_u16), Epoch::INITIAL)
                .dispatch();
            let next = targets
                .bind(SlotIndex::from(2_u16), Epoch::INITIAL)
                .dispatch();
            let slot_a = (driver.ready().make_slot(target_a)).expect("first ready slot");
            let busy = (driver.ready().make_slot(full)).expect("occupied ready slot");
            let new_slot = (driver.ready().make_slot(next)).expect("replacement ready slot");
            let original = (queue::Queue::try_new(driver, 1, ONE_LANE)).expect("original queue");
            let filled = (queue::Queue::try_new(driver, 1, ONE_LANE)).expect("filled queue");
            let mut wait = queue::Registration::<NonZero<usize>>::new();
            let mut occupied = queue::Registration::<NonZero<usize>>::new();
            assert!(matches!(
                wait.try_register(&original, 0, &wake::Waker::from(slot_a.target())),
                Ok(())
            ));
            assert!(matches!(
                occupied.try_register(&filled, 0, &wake::Waker::from(busy.target())),
                Ok(())
            ));
            assert!(matches!(
                wait.try_register(&filled, 0, &wake::Waker::from(new_slot.target())),
                Err(queue::Error::Active { .. })
            ));
            assert!(matches!(original.try_wake_one(0), Ok(wake::Once::Woke)));

            assert!(matches!(slot_a.take(), Readiness::Ready));
            assert!(!driver.ready().has_ready());
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}

#[test]
fn hot_path_has_no_alloc() {
    let mut reports = Events(Vec::new());

    ().run(
        settings::Config::default(),
        (),
        (),
        &mut reports,
        |_, _, core| {
            let driver = core.driver();

            let driver = driver.driver_ref();
            let target = driver
                .targets::<KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .dispatch();
            let ready = (driver.ready().make_slot(target)).expect("ready slot");
            let registry =
                queue::Queue::try_new(driver, 1, resident::Fixed::<1>).expect("queue registry");
            let mut wait = queue::Registration::<resident::Fixed<1>>::new();

            let ((), alloc) = Tracker::usage(|| {
                wait.try_register::<0>(&registry, &wake::Waker::from(ready.target()))
                    .expect("wake registration");
                assert!(matches!(registry.wake_one::<0>(), wake::Once::Woke));
                wait.clear();
            });
            assert_eq!(alloc, (0, 0));

            assert!(matches!(ready.take(), Readiness::Ready));
            assert!(!driver.ready().has_ready());
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}
