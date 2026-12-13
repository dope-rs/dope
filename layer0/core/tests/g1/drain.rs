
use dope_core::driver::{
    schedule::{
        self,
        ready::{
            Readiness,
            wake::{Drain, fanout, queue, table},
        },
    },
    settings,
};
use dope_test::harness::Executor;
use o3::depot::queue::resident;

use crate::common::wake::{FOUR_LANES, MANY_LANES, Ready};

#[test]
fn exhaustion_keeps_owner() {
    const COUNT: usize = schedule::LIMIT + 1;

    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), _| {
            let (_, driver, schedule) = core.split();
            let driver = driver.driver_ref();
            {
                let turn = schedule.begin();
                let work = turn.turn().app();
                let queued = queue::Queue::<_>::try_new(driver, 0, MANY_LANES).expect("queue");
                let exact = table::Table::try_new(driver, MANY_LANES.get()).expect("table");
                let handoff =
                    queue::Queue::<_, (), usize>::try_new(driver, 0, resident::Fixed::<4_096>)
                        .expect("handoff");
                let fanout = fanout::Set::try_new(driver, 0).expect("fanout");
                let reserve = work.share::<{ schedule::LIMIT }>();
                assert!(work.permit().is_some());
                queued.begin_drain();
                assert!(queued.drain_one(work) == Drain::Empty);
                assert!(!queued.is_draining());
                exact.begin_drain();
                assert!(exact.drain_one(work) == Drain::Empty);
                assert!(!exact.is_draining());
                handoff.begin_drain();
                assert!(handoff.drain_one(work) == Drain::Empty);
                fanout.publish();
                assert!(fanout.drain_one(work) == Drain::Empty);
                assert!(!fanout.has_pending());
                drop(reserve);
                assert_eq!(work.remaining(), schedule::LIMIT - 1);
                assert!(!turn.is_exhausted());
            }

            let [(q_slot, q), (q_next, next), (x_slot, x), (f_slot, f)] =
                [0, 1, 2, 3].map(|i| Ready::try_slot(driver, i).expect("ready slot"));
            let queued = queue::Queue::<_>::try_new(driver, 2, FOUR_LANES).expect("queue");
            let exact = table::Table::try_new(driver, 1).expect("table");
            let fanout = fanout::Set::try_new(driver, COUNT).expect("fanout");
            let [mut q_wait, mut q_second]: [queue::Registration; 2] = Default::default();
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
            for _ in 0..2 {
                assert!(queued.drain_one(work) == Drain::Woke);
            }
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
