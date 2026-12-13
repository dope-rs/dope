use common::wake::Ready;
use std::time::Instant;

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use dope_core::driver::{
    schedule::{
        clock::Sample,
        ready::{Readiness, wake, wake::table},
    },
    settings::{self, Config},
};
use dope_test::alloc::Tracker;
use dope_test::harness::Executor;

const CONFIG: Config = Config::new(
    settings::QueueLayout::fixed::<4096, 65_536>(),
    settings::Schedule::DEFAULT,
    settings::FileSlots::fixed::<0, 256>(),
    settings::Receive::fixed::<1024, { 64 * 1024 }>(),
    settings::Progress::BatchedWhenSupported,
);

#[test]
fn rearm_is_affine() {
    Executor((), CONFIG)
        .try_clean(|scope, _: &mut (), _| {
            let (_, context, schedule) = scope.split();
            let turn = schedule.begin_at(Sample::new(Instant::now()));
            let driver = context.driver_ref();
            let [(slot_a, wake_a), (slot_b, wake_b)] =
                [0, 1].map(|i| Ready::try_slot(driver, i).expect("ready slot"));
            let (registry, build) =
                Tracker::counts(|| table::Table::try_new(driver, 2).expect("exact table registry"));
            assert_eq!(build, [1, 0]);
            assert!(matches!(
                registry.try_slot(2),
                Err(bounds) if bounds.index == 2 && bounds.capacity == 2
            ));
            let first = registry.try_slot(0).expect("first table slot");
            let second = registry.try_slot(1).expect("second table slot");
            let source = table::Table::try_new(driver, 1).expect("source table");
            let source = source.try_slot(0).expect("source slot");

            Tracker::no_alloc(|| {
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
                assert!(slot_a.take() == Readiness::Ready);
                assert!(slot_b.take() == Readiness::Ready);
                assert!(!driver.ready().has_ready());

                let mut foreign = None;
                source
                    .try_keep(&mut foreign, &wake_b)
                    .expect("initial owner");
                assert!(matches!(
                    first.try_keep(&mut foreign, &wake_a),
                    Err(table::Error::Active { .. })
                ));
                assert!(source.wake() == wake::Once::Woke);
                assert!(slot_b.take() == Readiness::Ready);
                assert!(slot_a.take() == Readiness::Idle);
                assert!(!driver.ready().has_ready());
            });
            let ((), release) = Tracker::counts(move || assert!(!registry.has_waiters()));
            assert_eq!(release, [0, 1]);
        })
        .expect("native lifecycle");
}
