use std::num::NonZero;

use dope_core::driver::settings;
use o3::{
    base::cell::region,
    depot::queue::resident::{self, fifo::Scope},
};

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use dope_core::driver::schedule::ready::{
    Readiness,
    wake::{self, queue},
};
use dope_test::alloc::Tracker;
use dope_test::harness::Executor;

use crate::common::wake::{ONE_LANE, Ready, THREE_LANES, TWO_LANES};

#[test]
fn lanes_keep_fifo() {
    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), _| {
            let driver = core.driver_ref();
            let [(slot_a, a), (slot_b, b), (control, c)] =
                [0, 1, 2].map(|i| Ready::try_slot(driver, i).expect("ready slot"));
            for (capacity, cancel) in [(2, true), (3, false)] {
                region::Seed::scope(&mut (), |seed, ()| {
                    let queue =
                        queue::Queue::try_new(driver, capacity, Scope::new(TWO_LANES, seed))
                            .expect("scoped queue");
                    let lane = queue.try_index(1).expect("second lane");
                    let [mut first, mut second, mut peer] =
                        [const { queue::Registration::<Scope<'_>>::new() }; 3];
                    first.try_register(&queue, lane, &a).expect("first");
                    second.try_register(&queue, lane, &b).expect("second");
                    if !cancel {
                        let zero = queue.try_index(0).expect("control lane");
                        peer.try_register(&queue, zero, &c).expect("control");
                        assert!(queue.wake_first() == wake::Once::Woke);
                        assert!(control.take() == Readiness::Ready);
                        assert!(!driver.ready().has_ready());
                        assert!(queue.wake_first() == wake::Once::Empty);
                    }
                    assert!(queue.wake_one(lane) == wake::Once::Woke);
                    assert!(slot_a.take() == Readiness::Ready);
                    assert!(slot_b.take() == Readiness::Idle);
                    assert!(!driver.ready().has_ready());
                    let next = if cancel {
                        queue.cancel(&mut first)
                    } else {
                        queue.wake_one(lane)
                    };
                    assert!(next == wake::Once::Woke);
                    assert!(slot_b.take() == Readiness::Ready);
                    if cancel {
                        assert!(queue.cancel(&mut first) == wake::Once::Empty);
                        assert!(queue.cancel(&mut second) == wake::Once::Empty);
                    }
                    assert!(!driver.ready().has_ready());
                });
            }
        })
        .expect("native retirement");
}

#[test]
fn next_is_round_robin() {
    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), _| {
            let driver = core.driver_ref();
            let bound = [0, 1, 2].map(|i| Ready::try_slot(driver, i).expect("ready slot"));
            let registry = queue::Queue::try_new(driver, 3, THREE_LANES).expect("queue registry");
            let mut waiters = [const { queue::Registration::<NonZero<usize>>::new() }; 3];
            for ((wait, (_, address)), lane) in waiters.iter_mut().zip(&bound).zip([2, 2, 0]) {
                wait.try_register(&registry, lane, address)
                    .expect("register");
            }

            Tracker::no_alloc(|| {
                assert!(registry.has_waiters());
                for index in [0, 2, 1] {
                    assert!(matches!(registry.wake_next(), wake::Once::Woke));
                    assert!(matches!(bound[index].0.take(), Readiness::Ready));
                    assert!(!driver.ready().has_ready());
                }
                assert!(matches!(registry.wake_next(), wake::Once::Empty));
                assert!(!registry.has_waiters());
            });
        })
        .expect("native retirement");
}

#[test]
fn wake_reserves_rearm() {
    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), _| {
            let driver = core.driver_ref();
            let [(slot_a, a), (slot_b, b), (_next, next)] =
                [0, 1, 2].map(|i| Ready::try_slot(driver, i).expect("ready slot"));
            let registry = queue::Queue::try_new(driver, 1, TWO_LANES).expect("queue registry");
            let filled = queue::Queue::try_new(driver, 1, ONE_LANE).expect("destination");
            let [mut wait, mut overflow] =
                [const { queue::Registration::<NonZero<usize>>::new() }; 2];
            wait.try_register(&registry, 0, &a).expect("register");
            Tracker::no_alloc(|| {
                wait.try_register(&registry, 1, &a).expect("move");
                assert!(matches!(registry.try_wake_one(0), Ok(wake::Once::Empty)));
                assert!(matches!(registry.try_wake_one(1), Ok(wake::Once::Woke)));
            });
            assert!(wait.is_active());
            assert!(matches!(
                overflow.try_register(&registry, 0, &b),
                Err(queue::Error::Full { .. })
            ));

            assert!(matches!(slot_a.take(), Readiness::Ready));
            assert!(!driver.ready().has_ready());

            wait.try_register(&registry, 1, &b).expect("retarget");
            assert!(matches!(registry.try_wake_one(1), Ok(wake::Once::Woke)));
            assert!(matches!(slot_b.take(), Readiness::Ready));
            assert!(!driver.ready().has_ready());

            wait.clear();
            overflow.try_register(&registry, 0, &a).expect("released");
            wait.try_register(&filled, 0, &b).expect("occupied");
            assert!(matches!(
                overflow.try_register(&filled, 0, &next),
                Err(queue::Error::Active { .. })
            ));
            assert!(matches!(registry.try_wake_one(0), Ok(wake::Once::Woke)));
            assert!(matches!(slot_a.take(), Readiness::Ready));
            assert!(!driver.ready().has_ready());
        })
        .expect("native retirement");
}

#[test]
fn hot_path_has_no_alloc() {
    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), _| {
            let driver = core.driver_ref();
            let (ready, address) = Ready::try_slot(driver, 0).expect("ready slot");
            let registry =
                queue::Queue::try_new(driver, 1, resident::Fixed::<1>).expect("queue registry");
            let mut wait = queue::Registration::<resident::Fixed<1>>::new();

            Tracker::no_alloc(|| {
                wait.try_register::<0>(&registry, &address)
                    .expect("wake registration");
                assert!(matches!(registry.wake_one::<0>(), wake::Once::Woke));
                wait.clear();
            });

            assert!(matches!(ready.take(), Readiness::Ready));
            assert!(!driver.ready().has_ready());
        })
        .expect("native retirement");
}
