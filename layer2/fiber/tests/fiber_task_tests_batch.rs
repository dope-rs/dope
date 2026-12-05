use dope_test::harness::Executor;
use dope_test::reclaim::Events;
use std::{cell::Cell, pin::pin, rc::Rc, task::Poll};

use dope::core::driver::{
    route::{KeyTag, indices::SlotIndex},
    schedule::{
        self,
        ready::{Readiness, task::pool},
    },
    settings::Config,
};
use dope::core::executor::task::{
    Ready, Task,
    context::{Context, PollResult, wake::RootWaker},
};
use dope::manifold::timing::Throughput;
use dope_test::{alloc, alloc::Tracker};
use o3::base::num::Epoch;

use crate::common::storage::stores::DropOutput;
pub mod common;

use core::array::from_fn;

use dope::core::executor::task::batch::{Join, Pool};

use crate::common::schedule::tasks::fixtures::*;

#[global_allocator]
static ALLOCATOR: alloc::Tracker = Tracker::new();

#[test]
fn indexed_construction() {
    let mut reports = Events::default();

    Executor((), Config::for_profile::<Throughput>()).run(
        &mut reports,
        |session| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let core = driver.driver_ref();
            let root = core.ready().make_slot(
                core.targets::<KeyTag<0>>()
                    .bind(SlotIndex::ZERO, Epoch::INITIAL)
                    .dispatch(),
            );
            let root = (root).expect("ready slot");
            let target = root.target();
            let pool = Pool::<8>::try_new(RootWaker::from(target));
            let mut pool = (pool).expect("indexed batch pool");
            let mut calls = 0;
            let (poll, activity) = Tracker::usage(|| {
                let mut batch = pin!(Task::new(Join::from_fn(&mut pool, |index| {
                    assert_eq!(index.get(), calls);
                    calls += 1;
                    Ready::new(index.get())
                })));
                {
                    let mut context = Context::new(target, turn.turn().app(), &mut *driver);
                    Polled::polled(context.try_poll(batch.as_mut())).expect("poll budget")
                }
            });
            assert_eq!(calls, 8);
            assert_eq!(activity, (0, 0));
            let outputs = match poll {
                Poll::Ready(outputs) => Some(outputs),
                _ => None,
            }
            .expect("ready batch remained pending");
            let outputs = (outputs).expect("indexed batch");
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
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}

#[test]
fn construction_has_ceiling() {
    let mut reports = Events::default();

    Executor((), Config::for_profile::<Throughput>()).run(
        &mut reports,
        |session| {
            let driver = session.driver();
            let core = driver.driver_ref();
            let root = core.ready().make_slot(
                core.targets::<KeyTag<0>>()
                    .bind(SlotIndex::ZERO, Epoch::INITIAL)
                    .dispatch(),
            );
            let root = (root).expect("ready slot");
            let parent = RootWaker::from(root.target());

            let (inline, (allocs, bytes)) = Tracker::usage(|| Pool::<8>::try_new(parent));
            assert_eq!((allocs, bytes), (0, 0));
            let mut inline = (inline).expect("inline batch pool");
            let ((), (allocs, _)) = Tracker::usage(|| {
                let mut batch =
                    Join::<Ready<()>, 8>::from_array(&mut inline, from_fn(|_| Ready::new(())));
                assert!(batch.try_push(Ready::new(())).is_err());
            });
            assert_eq!(allocs, 0);

            let (medium, (allocs, _)) = Tracker::usage(|| Pool::<40>::try_new(parent));
            assert_eq!(allocs, 0);
            let mut medium = (medium).expect("medium batch pool");
            let ((), (allocs, _)) = Tracker::usage(|| {
                let mut batch = Join::<Ready<()>, 40>::new(&mut medium);
                for _ in 0..40 {
                    assert!(batch.try_push(Ready::new(())).is_ok());
                }
                assert!(batch.try_push(Ready::new(())).is_err());
            });
            assert_eq!(allocs, 0);

            let (large, (allocs, _)) = Tracker::usage(|| Pool::<512>::try_new(parent));
            assert_eq!(allocs, 0);
            let mut large = (large).expect("largest batch pool");
            let ((), (allocs, _)) = Tracker::usage(|| {
                let mut batch = Join::<Ready<()>, 512>::new(&mut large);
                assert!(batch.try_push(Ready::new(())).is_ok());
            });
            assert_eq!(allocs, 0);
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}

#[test]
fn batches_share_ceiling() {
    let mut reports = Events::default();

    Executor((), Config::for_profile::<Throughput>()).run(
        &mut reports,
        |session| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            const WIDTH: usize = 64;
            const BATCHES: usize = schedule::LIMIT / WIDTH;

            let core = driver.driver_ref();
            let targets = core.targets::<KeyTag<0>>();
            let root = core
                .ready()
                .make_slot(targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch());
            let root = (root).expect("ready slot");
            let target = root.target();
            let polls = Rc::new(Cell::new(0));
            let domain = Pool::<WIDTH>::try_new(RootWaker::from(target));
            let mut domain = (domain).expect("batch pool");

            {
                let mut context = Context::new(target, turn.turn().app(), &mut *driver);
                let (allocs, bytes) = Tracker::during(|| {
                    for _ in 0..BATCHES {
                        let fibers = from_fn(|index| Probe {
                            polls: Rc::clone(&polls),
                            ready: [true; WIDTH][index],
                        });
                        let mut batch =
                            pin!(Task::new(Join::<_, WIDTH>::from_array(&mut domain, fibers)));
                        assert!(
                            Polled::polled(context.try_poll(batch.as_mut()))
                                .expect("poll budget")
                                .is_ready()
                        );
                    }
                });
                assert_eq!((allocs, bytes), (0, 0));
                assert_eq!(polls.get(), BATCHES * WIDTH);

                let fibers = from_fn(|index| Probe {
                    polls: Rc::clone(&polls),
                    ready: [true; WIDTH][index],
                });
                let mut blocked =
                    pin!(Task::new(Join::<_, WIDTH>::from_array(&mut domain, fibers)));
                assert!(matches!(
                    context.try_poll(blocked.as_mut()),
                    PollResult::Exhausted
                ));
                assert_eq!(polls.get(), schedule::LIMIT);
            };
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}

#[test]
fn idle_retargets_root() {
    let mut reports = Events::default();

    Executor((), Config::for_profile::<Throughput>()).run(
        &mut reports,
        |session| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let core = driver.driver_ref();
            let targets = core.targets::<KeyTag<0>>();
            let first = core
                .ready()
                .make_slot(targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch());
            let first = (first).expect("first root slot");
            let second = core.ready().make_slot(
                targets
                    .bind(SlotIndex::from(1_u16), Epoch::INITIAL)
                    .dispatch(),
            );
            let second = (second).expect("second root slot");
            let domain = Pool::<1>::try_new(RootWaker::from(first.target()));
            let mut domain = (domain).expect("batch pool");

            {
                let mut context = Context::new(first.target(), turn.turn().app(), &mut *driver);
                let mut batch = pin!(Task::new(Join::<_, 1>::from_array(
                    &mut domain,
                    [Ready::new(())]
                )));
                assert!(
                    Polled::polled(context.try_poll(batch.as_mut()))
                        .expect("poll budget")
                        .is_ready()
                );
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
            assert!({
                let mut context = Context::new(second.target(), turn.turn().app(), &mut *driver);
                Polled::polled(context.try_poll(batch.as_mut()))
                    .expect("poll budget")
                    .is_pending()
            });
            let wake = wake.take();
            let wake = (wake).expect("child wake");
            wake.wake();

            assert!(matches!(first.take(), Readiness::Idle));
            assert!(matches!(second.take(), Readiness::Ready));
            assert_eq!(polls.get(), 1);
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}

#[test]
fn nested_wake_reaches_root() {
    let mut reports = Events::default();
    Executor((), Config::for_profile::<Throughput>()).run(
        &mut reports,
        |session| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let core = driver.driver_ref();
            let dispatch = core
                .targets::<KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .dispatch();
            let root = core.ready().make_slot(dispatch).expect("root slot");
            let target = root.target();
            let mut inner = Pool::<1>::try_new(RootWaker::from(target)).expect("inner pool");
            let mut outer = Pool::<1>::try_new(RootWaker::from(target)).expect("outer pool");
            let wake = Rc::new(Cell::new(None));
            let polls = Rc::new(Cell::new(0));
            let drops = Rc::new(Cell::new(0));
            let ready = Rc::new(Cell::new(false));
            let mut child = Join::new(&mut inner);
            assert!(
                child
                    .try_push(CaptureReady {
                        wake: Rc::clone(&wake),
                        polls: Rc::clone(&polls),
                        drops: Rc::clone(&drops),
                        ready: Rc::clone(&ready),
                        output: 7,
                    })
                    .is_ok()
            );
            let mut batch = pin!(Task::new(Join::from_array(&mut outer, [child],)));
            {
                let mut context = Context::new(target, turn.turn().app(), &mut *driver);
                assert!(
                    Polled::polled(context.try_poll(batch.as_mut()))
                        .expect("poll budget")
                        .is_pending()
                );
                assert_eq!(polls.get(), 1);
                wake.take().expect("first leaf wake").wake();
                assert!(matches!(root.take(), Readiness::Ready));
                assert!(
                    Polled::polled(context.try_poll(batch.as_mut()))
                        .expect("poll budget")
                        .is_pending()
                );
                ready.set(true);
                wake.take().expect("leaf wake").wake();
                assert!(matches!(root.take(), Readiness::Ready));
                let Poll::Ready(Ok(mut output)) =
                    Polled::polled(context.try_poll(batch.as_mut())).expect("poll budget")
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
            assert_eq!((polls.get(), drops.get()), (3, 1));
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}

#[test]
fn rejects_foreign_wake() {
    use dope::core::executor::task::PollFn;
    use std::{mem, pin::Pin};

    let mut reports = Events::default();
    Executor((), Config::for_profile::<Throughput>()).run(
        &mut reports,
        |session| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let core = driver.driver_ref();
            let dispatch = core
                .targets::<KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .dispatch();
            let root = core.ready().make_slot(dispatch).expect("root slot");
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
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}

#[test]
fn changed_root_reclaims() {
    use dope::core::executor::task::batch::{Error, RootError};

    let mut reports = Events::default();
    Executor((), Config::for_profile::<Throughput>()).run(
        &mut reports,
        |session| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let core = driver.driver_ref();
            let roots = from_fn::<_, 2, _>(|index| {
                core.ready()
                    .make_slot(
                        core.targets::<KeyTag<0>>()
                            .bind(SlotIndex::from(index as u16), Epoch::INITIAL)
                            .dispatch(),
                    )
                    .expect("root slot")
            });
            let targets = roots.each_ref().map(|root| root.target());
            let ids = targets.map(|target| {
                pool::Root::try_new(target.into())
                    .expect("root identity")
                    .id()
            });
            let mut pool = Pool::<1>::try_new(RootWaker::from(targets[0])).expect("batch pool");
            let wake = Rc::new(Cell::new(None));
            let polls = Rc::new(Cell::new(0));
            let drops = Rc::new(Cell::new(0));
            {
                let mut batch = pin!(Task::new(Join::from_array(
                    &mut pool,
                    [CaptureReady {
                        wake: Rc::clone(&wake),
                        drops: Rc::clone(&drops),
                        polls: Rc::clone(&polls),
                        ready: Rc::new(Cell::new(false)),
                        output: 0,
                    }],
                )));
                for (index, target) in targets.into_iter().enumerate() {
                    let poll = {
                        let mut context = Context::new(target, turn.turn().app(), &mut *driver);
                        Polled::polled(context.try_poll(batch.as_mut())).expect("poll budget")
                    };
                    if index == 0 {
                        assert!(poll.is_pending());
                    } else {
                        assert!(matches!(
                            poll,
                            Poll::Ready(Err(Error::Root(RootError::Changed { active, observed })))
                                if [active, observed] == ids
                        ));
                    }
                }
            }
            assert_eq!((polls.get(), drops.get()), (1, 1));
            wake.take().expect("cancelled child wake").wake();
            for root in &roots {
                assert!(matches!(root.take(), Readiness::Idle));
            }

            let mut batch = pin!(Task::new(Join::from_array(&mut pool, [Ready::new(())])));
            let poll = {
                let mut context = Context::new(targets[1], turn.turn().app(), &mut *driver);
                Polled::polled(context.try_poll(batch.as_mut())).expect("poll budget")
            };
            assert!(matches!(poll, Poll::Ready(Ok(_))));
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}
