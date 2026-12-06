use o3::base::num::Epoch;
use std::time::Instant;

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use dope_core::driver::{
    route::{KeyTag, indices::SlotIndex},
    schedule::{
        clock::Sample,
        ready::{Readiness, wake, wake::table},
    },
    settings::{self, Config},
};
use dope_test::harness::Executor;
use dope_test::{alloc::Tracker, reclaim};

const CONFIG: Config = Config::new(
    settings::QueueLayout::fixed::<4096, 65_536>(),
    settings::Schedule::DEFAULT,
    settings::FileSlots::fixed::<0, 256>(),
    settings::Receive::fixed::<1024, { 64 * 1024 }>(),
    settings::Domain::ZERO,
    settings::Progress::BatchedWhenSupported,
);

#[test]
fn rearm_is_affine() {
    let mut reports = reclaim::Events(Vec::new());
    Executor((), CONFIG)
        .try_run(&mut reports, |scope| {
            let (_, context, schedule) = scope.split();
            let turn = schedule.begin_at(Sample::new(Instant::now()));
            let driver = context.context();
            let driver = driver.driver_ref();
            let targets = driver.targets::<KeyTag<0>>();
            let target_a = targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch();
            let target_b = targets
                .bind(SlotIndex::from(1_u16), Epoch::INITIAL)
                .dispatch();
            let slot_a = (driver.ready().make_slot(target_a)).expect("first ready slot");
            let slot_b = (driver.ready().make_slot(target_b)).expect("second ready slot");
            let (registry, build) =
                Tracker::counts(|| table::Table::try_new(driver, 2).expect("exact table registry"));
            assert_eq!(build, [1, 0]);
            assert!(matches!(
                registry.try_slot(2),
                Err(bounds) if bounds.index == 2 && bounds.len == 2
            ));
            let first = registry.try_slot(0).expect("first table slot");
            let second = registry.try_slot(1).expect("second table slot");
            let wake_a = wake::Waker::from(slot_a.target());
            let wake_b = wake::Waker::from(slot_b.target());

            let ((), alloc) = Tracker::usage(|| {
                let mut wait = None;
                let mut occupied = None;
                first.try_keep(&mut wait, &wake_a).expect("first owner");
                assert!(matches!(
                    first.try_keep(&mut occupied, &wake_b),
                    Err(table::Error::Occupied { .. })
                ));
                assert!(matches!(
                    second.try_keep(&mut wait, &wake_b),
                    Err(table::Error::Active { .. })
                ));
                first.try_keep(&mut wait, &wake_b).expect("replace wake");
                assert!(matches!(first.wake(), wake::Once::Woke));
                first
                    .try_keep(&mut wait, &wake_a)
                    .expect("rearm parked owner");
                let work = turn.turn().app();
                let left = work.remaining();
                assert!(registry.drain_one(work) == wake::Drain::Empty);
                assert_eq!(work.remaining(), left);
                registry.begin_drain();
                assert!(matches!(
                    first.try_keep(&mut wait, &wake_b),
                    Err(table::Error::Draining { .. })
                ));
                assert!(registry.drain_one(work) == wake::Drain::Woke);
                assert_eq!(work.remaining(), left - 1);
                assert!(registry.drain_one(work) == wake::Drain::Empty);
                assert_eq!(work.remaining(), left - 1);
                assert!(!registry.is_draining());
                drop(wait);
                first
                    .try_keep(&mut occupied, &wake_a)
                    .expect("reuse after release");
            });
            assert_eq!(alloc, (0, 0));

            assert!(matches!(slot_a.take(), Readiness::Ready));
            assert!(matches!(slot_b.take(), Readiness::Ready));
            assert!(!driver.ready().has_ready());
            let ((), release) = Tracker::counts(move || assert!(!registry.has_waiters()));
            assert_eq!(release, [0, 1]);
        })
        .expect("native lifecycle");
    assert!(
        reports.0.is_empty(),
        "unexpected reclaimed operations: {:?}",
        reports.0
    );
}

#[test]
fn foreign_keeps_owner() {
    let mut reports = reclaim::Events(Vec::new());
    Executor((), CONFIG)
        .try_run(&mut reports, |scope| {
            let (_, context, schedule) = scope.split();
            let _turn = schedule.begin_at(Sample::new(Instant::now()));
            let driver = context.context();
            let driver = driver.driver_ref();
            let targets = driver.targets::<KeyTag<0>>();
            let old = targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch();
            let full = targets
                .bind(SlotIndex::from(1_u16), Epoch::INITIAL)
                .dispatch();
            let old_slot = (driver.ready().make_slot(old)).expect("original ready slot");
            let busy = (driver.ready().make_slot(full)).expect("occupied ready slot");
            let source = (table::Table::try_new(driver, 1)).expect("source table");
            let dst = table::Table::try_new(driver, 2).expect("exact table");
            let source = source.try_slot(0).expect("source slot");
            let dst = dst.try_slot(0).expect("destination slot");
            let mut wait = None;
            let mut occupied = None;
            let next = wake::Waker::from(busy.target());
            source
                .try_keep(&mut wait, &wake::Waker::from(old_slot.target()))
                .expect("initial owner");
            dst.try_keep(&mut occupied, &next)
                .expect("occupied destination");
            assert!(matches!(
                dst.try_keep(&mut wait, &next),
                Err(table::Error::Active { .. })
            ));
            assert!(
                matches!(source.wake(), wake::Once::Woke),
                "failed move must retain the source",
            );
            assert!(matches!(old_slot.take(), Readiness::Ready));
            assert!(matches!(busy.take(), Readiness::Idle));
            assert!(!driver.ready().has_ready());
        })
        .expect("native lifecycle");
    assert!(
        reports.0.is_empty(),
        "unexpected reclaimed operations: {:?}",
        reports.0
    );
}
