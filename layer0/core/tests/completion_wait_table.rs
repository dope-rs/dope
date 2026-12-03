use o3::base::num::Epoch;
use std::time::Instant;

use dope_core::executor::Build as _;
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
    ().run(
        CONFIG,
        (),
        (),
        &mut reports,
        |(), _, scope| {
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
                registry.try_wake_one(2),
                Err(bounds) if bounds.index == 2 && bounds.len == 2
            ));
            let mut wait = table::Registration::new();
            let mut occupied = table::Registration::new();

            let ((), alloc) = Tracker::usage(|| {
                assert!(matches!(
                    registry.try_register(0, &mut wait, &wake::Waker::from(slot_a.target())),
                    Ok(())
                ));
                assert!(matches!(
                    registry.try_register(0, &mut occupied, &wake::Waker::from(slot_b.target())),
                    Err(table::Error::Occupied { .. })
                ));
                assert!(matches!(
                    registry.try_register(1, &mut wait, &wake::Waker::from(slot_b.target())),
                    Err(table::Error::Active { .. })
                ));
                assert!(matches!(
                    registry.try_register(0, &mut wait, &wake::Waker::from(slot_b.target())),
                    Ok(())
                ));
                assert!(matches!(registry.try_wake_one(0), Ok(wake::Once::Woke)));
                assert!(matches!(
                    registry.try_register(0, &mut wait, &wake::Waker::from(slot_a.target())),
                    Ok(())
                ));
                let work = turn.turn().app();
                let left = work.remaining();
                assert!(registry.drain_one(work) == wake::Drain::Empty);
                assert_eq!(work.remaining(), left);
                registry.begin_drain();
                assert!(matches!(
                    registry.try_register(0, &mut wait, &wake::Waker::from(slot_b.target())),
                    Err(table::Error::Draining { .. })
                ));
                assert!(registry.drain_one(work) == wake::Drain::Woke);
                assert_eq!(work.remaining(), left - 1);
                assert!(registry.drain_one(work) == wake::Drain::Empty);
                assert_eq!(work.remaining(), left - 1);
                assert!(!registry.is_draining());
                wait.clear();
                assert!(matches!(
                    registry.try_register(0, &mut occupied, &wake::Waker::from(slot_a.target())),
                    Ok(())
                ));
                occupied.clear();
            });
            assert_eq!(alloc, (0, 0));

            assert!(matches!(slot_a.take(), Readiness::Ready));
            assert!(matches!(slot_b.take(), Readiness::Ready));
            assert!(!driver.ready().has_ready());
            drop((wait, occupied));
            let ((), release) = Tracker::counts(move || assert!(!registry.has_waiters()));
            assert_eq!(release, [0, 1]);
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(
        reports.0.is_empty(),
        "unexpected reclaimed operations: {:?}",
        reports.0
    );
}

#[test]
fn foreign_keeps_owner() {
    let mut reports = reclaim::Events(Vec::new());
    ().run(
        CONFIG,
        (),
        (),
        &mut reports,
        |(), _, scope| {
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
            let mut wait = table::Registration::new();
            let mut occupied = table::Registration::new();

            assert!(matches!(
                source.try_register(0, &mut wait, &wake::Waker::from(old_slot.target())),
                Ok(())
            ));
            assert!(matches!(
                dst.try_register(0, &mut occupied, &wake::Waker::from(busy.target())),
                Ok(())
            ));
            assert!(matches!(
                dst.try_register(0, &mut wait, &wake::Waker::from(busy.target())),
                Err(table::Error::Active { .. })
            ));
            assert!(
                matches!(source.try_wake_one(0), Ok(wake::Once::Woke)),
                "failed move must retain the source",
            );
            wait.clear();

            assert!(matches!(old_slot.take(), Readiness::Ready));
            assert!(matches!(busy.take(), Readiness::Idle));
            assert!(!driver.ready().has_ready());
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(
        reports.0.is_empty(),
        "unexpected reclaimed operations: {:?}",
        reports.0
    );
}
