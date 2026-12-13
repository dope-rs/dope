use dope_test::{harness::Executor, turn::Harness};
use std::{cell::Cell, pin::pin, rc::Rc, task::Poll};

use dope::core::driver::{
    schedule::{
        self,
        app::PollResult,
        ready::{Readiness, node::pool},
    },
    settings::Config,
};
use dope::manifold::timing::Throughput;
use dope_fiber::task::{Ready, Task, context::Context, context::wake::RootWaker};
use dope_test::{alloc, alloc::Tracker};
use o3::depot::array;

use crate::common::storage::stores::DropOutput;
pub mod common;

use core::array::from_fn;

use dope_fiber::task::{batch::Join, batch::Pool};

use crate::common::schedule::tasks::fixtures::*;

#[global_allocator]
static ALLOCATOR: alloc::Tracker = Tracker::new();

#[test]
fn indexed_construction() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|session, (), _| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
            let target = root.target();
            let mut pool = Pool::<8>::try_new(RootWaker::from(target)).expect("indexed batch pool");
            let mut calls = 0;
            let poll = Tracker::no_alloc(|| {
                let mut batch = pin!(Task::new(Join::from_fn(&mut pool, |index| {
                    let position = array::raw::BitIndex::index(index);
                    assert_eq!(position, calls);
                    calls += 1;
                    Ready::new(position)
                })));
                Context::new(target, turn.turn().app(), driver).try_poll(batch.as_mut())
            });
            assert_eq!(calls, 8);
            let PollResult::Polled(Poll::Ready(Ok(outputs))) = poll else {
                panic!("indexed batch");
            };
            assert!(outputs.eq(0..8));

            let drops = Rc::new(Cell::new(0));
            let input: [_; 8] = from_fn(|index| {
                (
                    index,
                    DropOutput {
                        drops: Rc::clone(&drops),
                    },
                )
            });
            let mut calls = 0;
            let batch = Join::from_map(&mut pool, input, |(index, owner)| {
                assert_eq!(index, calls);
                calls += 1;
                Ready::new(owner)
            });
            assert_eq!(calls, 8);
            assert_eq!(drops.get(), 0);
            drop(batch);
            assert_eq!(drops.get(), 8);
        })
        .expect("native lifecycle");
}

#[test]
fn construction_has_ceiling() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|session, (), _| {
            let driver = session.driver();
            let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
            let parent = RootWaker::from(root.target());

            let mut inline =
                Tracker::no_alloc(|| Pool::<8>::try_new(parent)).expect("inline batch pool");
            Tracker::no_alloc(|| {
                let mut batch =
                    Join::<Ready<()>, 8>::from_array(&mut inline, from_fn(|_| Ready::new(())));
                assert!(batch.try_push(Ready::new(())).is_err());
            });
            let mut medium =
                Tracker::no_alloc(|| Pool::<40>::try_new(parent)).expect("medium batch pool");
            Tracker::no_alloc(|| {
                let mut batch = Join::<Ready<()>, 40>::new(&mut medium);
                for _ in 0..40 {
                    assert!(batch.try_push(Ready::new(())).is_ok());
                }
                assert!(batch.try_push(Ready::new(())).is_err());
            });
            let mut large =
                Tracker::no_alloc(|| Pool::<512>::try_new(parent)).expect("largest batch pool");
            Tracker::no_alloc(|| {
                let mut batch = Join::<Ready<()>, 512>::new(&mut large);
                assert!(batch.try_push(Ready::new(())).is_ok());
            });
        })
        .expect("native lifecycle");
}

#[test]
fn batches_share_ceiling() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|session, (), _| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            const WIDTH: usize = 64;
            const BATCHES: usize = schedule::LIMIT / WIDTH;

            let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
            let target = root.target();
            let polls = Cell::new(0);
            let probe = Probe {
                polls: &polls,
                ready: &Cell::new(Some(1_usize)),
            };
            let mut domain = Pool::<WIDTH>::try_new(target.into()).expect("batch pool");
            let mut context = Context::new(target, turn.turn().app(), driver);
            Tracker::no_alloc(|| {
                for _ in 0..BATCHES {
                    let mut batch = pin!(Task::new(Join::from_array(&mut domain, [probe; WIDTH])));
                    assert!(matches!(
                        context.try_poll(batch.as_mut()),
                        PollResult::Polled(Poll::Ready(Ok(_)))
                    ));
                }
            });
            assert_eq!(polls.get(), BATCHES * WIDTH);
            let mut blocked = pin!(Task::new(Join::from_array(&mut domain, [probe; WIDTH])));
            assert!(matches!(
                context.try_poll(blocked.as_mut()),
                PollResult::Exhausted
            ));
            assert_eq!(polls.get(), schedule::LIMIT);
        })
        .expect("native lifecycle");
}

#[test]
fn idle_retargets_root() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|session, (), _| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let [first, second] = driver.driver_ref().try_roots().expect("root slots");
            let mut domain = Pool::<1>::try_new(first.target().into()).expect("batch pool");

            {
                let mut context = Context::new(first.target(), turn.turn().app(), &mut *driver);
                let mut batch = pin!(Task::new(Join::<_, 1>::from_array(
                    &mut domain,
                    [Ready::new(())]
                )));
                assert!(matches!(
                    context.try_poll(batch.as_mut()),
                    PollResult::Polled(Poll::Ready(Ok(_)))
                ));
            };

            let wake = Rc::new(Cell::new(None));
            let polls = Rc::new(Cell::new(0));
            let mut batch = pin!(Task::new(Join::<_, 1>::from_array(
                &mut domain,
                [WakeProbe {
                    polls: Rc::clone(&polls),
                    wake: Rc::clone(&wake),
                }],
            )));
            assert!(matches!(
                Context::new(second.target(), turn.turn().app(), driver).try_poll(batch.as_mut()),
                PollResult::Polled(Poll::Pending)
            ));
            wake.take().expect("child wake").wake();

            assert!(matches!(first.take(), Readiness::Idle));
            assert!(matches!(second.take(), Readiness::Ready));
            assert_eq!(polls.get(), 1);
        })
        .expect("native lifecycle");
}

#[test]
fn nested_wake_reaches_root() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|session, (), _| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("root slot");
            let target = root.target();
            let mut inner = Pool::<1>::try_new(RootWaker::from(target)).expect("inner pool");
            let mut outer = Pool::<1>::try_new(RootWaker::from(target)).expect("outer pool");
            let state = Capture::default();
            let ready = Cell::new(false);
            let mut child = Join::new(&mut inner);
            assert!(
                child
                    .try_push(CaptureReady {
                        state: &state,
                        ready: &ready,
                        output: 7,
                    })
                    .is_ok()
            );
            let mut batch = pin!(Task::new(Join::from_array(&mut outer, [child],)));
            {
                let mut context = Context::new(target, turn.turn().app(), &mut *driver);
                for polls in 1..=2 {
                    assert!(matches!(
                        context.try_poll(batch.as_mut()),
                        PollResult::Polled(Poll::Pending)
                    ));
                    assert_eq!(state.polls.get(), polls);
                    ready.set(polls == 2);
                    state.wake.take().expect("leaf wake").wake();
                    assert!(matches!(root.take(), Readiness::Ready));
                }
                let PollResult::Polled(Poll::Ready(Ok(mut output))) =
                    context.try_poll(batch.as_mut())
                else {
                    panic!("late leaf wake did not reach nested batch");
                };
                assert!(
                    output
                        .next()
                        .expect("outer child")
                        .expect("inner batch")
                        .eq([7])
                );
            };
            assert_eq!((state.polls.get(), state.drops.get()), (3, 1));
        })
        .expect("native lifecycle");
}

#[test]
fn rejects_foreign_wake() {
    use dope_fiber::task::PollFn;
    use std::{mem, pin::Pin};

    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|session, (), _| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("root slot");
            let target = root.target();
            let mut pool = Pool::<2>::try_new(target.into()).expect("two task credits");
            let mut cx = Context::new(target, turn.turn().app(), driver);
            let old = Cell::new(None);
            let mut first = Join::new(&mut pool);
            assert!(
                first
                    .try_push(PollFn::new(|cx| {
                        old.set(Some(cx.completion()));
                        Poll::<()>::Pending
                    }))
                    .is_ok()
            );
            let mut first = Task::new(first);
            assert!(cx.poll(Pin::new(&mut first)).is_pending());
            mem::forget(first);

            let wake = Cell::new(None);
            let mut next = Join::new(&mut pool);
            assert!(
                next.try_push(PollFn::new(|cx| {
                    if wake.replace(Some(cx.completion())).is_some() {
                        Poll::Ready(7)
                    } else {
                        Poll::Pending
                    }
                }))
                .is_ok()
            );
            let mut next = pin!(Task::new(next));
            assert!(cx.poll(next.as_mut()).is_pending());
            old.take().expect("first wake").wake();
            assert!(cx.poll(next.as_mut()).is_pending());
            wake.get().expect("current wake").wake();
            let Poll::Ready(Ok(outputs)) = cx.poll(next.as_mut()) else {
                panic!("current member");
            };
            assert!(outputs.eq([7]));
        })
        .expect("native lifecycle");
}

#[test]
fn changed_root_reclaims() {
    use dope_fiber::task::{batch::Error, batch::RootError};

    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|session, (), _| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let roots = driver.driver_ref().try_roots().expect("root slots");
            let targets = roots.each_ref().map(|root| root.target());
            let ids = targets.map(|target| {
                pool::Root::try_new(target.into())
                    .expect("root identity")
                    .id()
            });
            let mut pool = Pool::<1>::try_new(RootWaker::from(targets[0])).expect("batch pool");
            let state = Capture::default();
            let ready = Cell::new(false);
            {
                let mut batch = pin!(Task::new(Join::from_array(
                    &mut pool,
                    [CaptureReady {
                        state: &state,
                        ready: &ready,
                        output: 0,
                    }],
                )));
                for (index, target) in targets.into_iter().enumerate() {
                    let poll = Context::new(target, turn.turn().app(), driver).try_poll(batch.as_mut());
                    if index == 0 {
                        assert!(matches!(poll, PollResult::Polled(Poll::Pending)));
                    } else {
                        assert!(matches!(
                            poll,
                            PollResult::Polled(Poll::Ready(Err(Error::Root(RootError::Changed { active, observed }))))
                                if [active, observed] == ids
                        ));
                    }
                }
            }
            assert_eq!((state.polls.get(), state.drops.get()), (1, 1));
            state.wake.take().expect("cancelled child wake").wake();
            for root in &roots {
                assert!(matches!(root.take(), Readiness::Idle));
            }

            let mut batch = pin!(Task::new(Join::from_array(&mut pool, [Ready::new(())])));
            let poll = Context::new(targets[1], turn.turn().app(), driver).try_poll(batch.as_mut());
            assert!(matches!(poll, PollResult::Polled(Poll::Ready(Ok(_)))));
        })
        .expect("native lifecycle");
}
