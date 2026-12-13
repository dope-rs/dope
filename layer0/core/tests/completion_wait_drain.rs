use std::num::NonZero;

use dope_core::driver::settings;
use o3::depot::queue::resident;

pub mod common;

use dope_core::driver::schedule::{
    self,
    ready::{
        Readiness,
        wake::{Drain, fanout, queue, table},
    },
};

use dope_test::harness::Executor;

use crate::common::wake::{FOUR_LANES, MANY_LANES, Ready};

#[test]
fn exhaustion_keeps_owner() {
    const COUNT: usize = schedule::LIMIT + 1;

    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), _| {
            let (_, driver, schedule) = core.split();
            let driver = driver.driver_ref();
            let [(q_slot, q), (q_next, next), (x_slot, x), (f_slot, f)] =
                [0, 1, 2, 3].map(|i| Ready::try_slot(driver, i).expect("ready slot"));
            let queued =
                (queue::Queue::<_>::try_new(driver, 2, FOUR_LANES)).expect("queue registry");
            let exact = (table::Table::try_new(driver, 1)).expect("exact registry");
            let fanout = (fanout::Set::try_new(driver, COUNT)).expect("fanout registry");
            let mut q_wait = queue::Registration::<NonZero<usize>>::new();
            let mut q_second = queue::Registration::<NonZero<usize>>::new();
            let mut x_wait = None;
            let mut f_wait = [const { fanout::Registration::new() }; COUNT];

            q_wait.try_register(&queued, 3, &q).expect("first");
            q_second.try_register(&queued, 3, &next).expect("second");
            exact
                .try_slot(0)
                .expect("exact slot")
                .try_keep(&mut x_wait, &x)
                .expect("keep");
            for slot in &mut f_wait {
                fanout.try_register(slot, &f).expect("fanout subscription");
            }
            queued.begin_drain();
            exact.begin_drain();
            fanout.publish();

            {
                let turn = schedule.begin();
                let work = turn.turn().app();
                {
                    let _reserve = work.share::<{ schedule::LIMIT }>();
                    assert!(work.permit().is_some());
                    assert!(exact.drain_one(work) == Drain::Exhausted);
                }
                assert_eq!(work.remaining(), schedule::LIMIT - 1);
                assert!(turn.is_exhausted());
                assert!(!driver.ready().has_ready());
            }
            {
                let turn = schedule.begin();
                assert!(!turn.is_exhausted());
                let work = turn.turn().app();
                {
                    let _reserve = work.share::<2>();
                    for _ in 0..schedule::LIMIT / 2 {
                        assert!(fanout.drain_one(work) == Drain::Woke);
                    }
                    assert!(fanout.drain_one(work) == Drain::Exhausted);
                    assert!(queued.drain_one(work) == Drain::Exhausted);
                }
                assert_eq!(work.remaining(), schedule::LIMIT / 2);
                assert!(matches!(f_slot.take(), Readiness::Ready));
                assert!(!driver.ready().has_ready());
                assert!(turn.is_exhausted());
            }
            assert!(queued.has_waiters());
            assert!(queued.is_draining());
            assert!(exact.has_waiters());
            assert!(q_wait.is_active());
            assert!(q_second.is_active());

            let turn = schedule.begin();
            assert!(!turn.is_exhausted());
            let work = turn.turn().app();
            for _ in schedule::LIMIT / 2..COUNT {
                assert!(fanout.drain_one(work) == Drain::Woke);
            }
            assert!(fanout.drain_one(work) == Drain::Empty);
            assert!(!fanout.has_pending());
            assert!(queued.drain_one(work) == Drain::Woke);
            assert!(queued.drain_one(work) == Drain::Woke);
            assert!(queued.drain_one(work) == Drain::Empty);
            assert!(exact.drain_one(work) == Drain::Woke);
            assert!(exact.drain_one(work) == Drain::Empty);
            for slot in [&q_slot, &q_next, &x_slot, &f_slot] {
                assert!(matches!(slot.take(), Readiness::Ready));
            }
            assert!(!driver.ready().has_ready());
            assert!(!turn.is_exhausted());
        })
        .expect("native retirement");
}
#[test]
fn empty_costs_no_budget() {
    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), _| {
            let (_, life, schedule) = core.split();
            let turn = schedule.begin();
            let driver = life.driver_ref();
            let registry =
                (queue::Queue::<_>::try_new(driver, 0, MANY_LANES)).expect("queue registry");
            let exact = (table::Table::try_new(driver, 4_096)).expect("exact table registry");
            let handoff =
                (queue::Queue::<_, (), usize>::try_new(driver, 0, resident::Fixed::<4_096>))
                    .expect("handoff registry");
            let fanout = (fanout::Set::try_new(driver, 0)).expect("fanout set");
            let work = turn.turn().app();
            {
                let _reserve = work.share::<{ schedule::LIMIT }>();
                assert!(work.permit().is_some());
                registry.begin_drain();
                assert!((registry.drain_one(work)) == (Drain::Empty));
                assert!(!registry.is_draining());
                exact.begin_drain();
                assert!((exact.drain_one(work)) == (Drain::Empty));
                assert!(!exact.is_draining());
                handoff.begin_drain();
                assert!((handoff.drain_one(work)) == (Drain::Empty));
                fanout.publish();
                assert!((fanout.drain_one(work)) == (Drain::Empty));
                assert!(!fanout.has_pending());
            }
            assert_eq!(work.remaining(), schedule::LIMIT - 1);
            assert!(!turn.is_exhausted());
        })
        .expect("native retirement");
}
