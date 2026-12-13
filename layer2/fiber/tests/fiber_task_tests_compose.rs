use dope_test::{harness::Executor, turn::Harness};
use o3::{base::Either, mem::slot};
use std::{
    cell::Cell,
    ops::ControlFlow,
    pin::{Pin, pin},
    ptr,
    rc::Rc,
    task::Poll,
};

use dope::core::driver::{
    self,
    schedule::{self, app::PollResult},
    settings::Config,
};
use dope::manifold::timing::Throughput;
use dope_fiber::task::{
    Fiber, Join, PollFn, Race, Ready, Task,
    context::{Child, Context},
};
use dope_test::{alloc, alloc::Tracker};

use crate::common::storage::{
    stores::DropOutput,
    streams::{Producer, State},
};
pub mod common;

use crate::common::schedule::tasks::fixtures::*;

#[global_allocator]
static ALLOCATOR: alloc::Tracker = Tracker::new();

fn nested<'d, F: Fiber<'d>>(fiber: F) -> impl Fiber<'d, Output = F::Output> {
    dope_fiber::fiber!('d => async move { fiber.await })
}

fn lexical_scope<'d>(
    failed: bool,
    entered: &Cell<usize>,
    retained: Rc<()>,
) -> impl Fiber<'d, Output = Result<(), usize>> {
    dope_fiber::fiber!('d => async move {
        Ready::new(()).await;
        Ready::new(()).await;
        let outcome: Result<(), usize> = async {
            let _retained = retained;
            entered.set(1);
            if !failed {
                return Ok(());
            }
            Err::<bool, u8>(7)?;
            Ok(())
        }.await;
        entered.set(2);
        outcome
    })
}

fn poll_twice<'d, F>(
    mut fiber: Pin<&mut Task<F>>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::Local<'d>,
) where
    F: Fiber<'d>,
{
    let work = turn.app();
    let _share = work.share::<{ schedule::LIMIT.div_ceil(3) }>();
    assert_eq!(work.remaining(), 3);
    let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
    let mut context = Context::new(root.target(), work, driver);
    for _ in 0..2 {
        assert!(matches!(
            context.try_poll(fiber.as_mut()),
            PollResult::Polled(Poll::Pending)
        ));
    }
    assert!(work.permit().is_none());
}

#[test]
fn awaits_share_ceiling() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|session, (), _| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let work = turn.turn().app();
            let driver = context.context();
            {
                let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
                let done = Cell::new(0);
                let observed = &done;
                let mut fiber = pin!(Task::new(dope_fiber::fiber!('_ => async move {
                    loop {
                        async { Ready::new(()).await }.await;
                        observed.set(observed.get() + 1);
                    }
                })));
                assert!(matches!(
                    Context::new(root.target(), work, driver).try_poll(fiber.as_mut()),
                    PollResult::Polled(Poll::Pending)
                ));
                assert_eq!(done.get(), schedule::LIMIT);
                assert!(work.permit().is_none());
            }
            let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
            let mut context = Context::new(root.target(), work, driver);
            let built = Cell::new(0);
            let observed = &built;
            let mut lazy = pin!(Task::new(dope_fiber::fiber!('_ => async move {
                observed.set(observed.get() + 1);
                Ready::new(()).await
            })));
            assert!(matches!(
                context.try_poll(lazy.as_mut()),
                PollResult::Exhausted
            ));
            assert_eq!(built.get(), 0);
            let entered = Cell::new(0);
            let retained = Rc::new(());
            let mut lexical = pin!(Task::new(lexical_scope(
                false,
                &entered,
                Rc::clone(&retained),
            )));
            assert!(matches!(
                context.try_poll(lexical.as_mut()),
                PollResult::Exhausted
            ));
            assert_eq!(entered.get(), 0);
            assert_eq!(Rc::strong_count(&retained), 2);
            assert!(work.permit().is_none());
        })
        .expect("native lifecycle");
}

#[test]
fn last_credit_admits() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|session, (), _| {
            let (_, context, control) = session.split();
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
            for (failed, expected) in [(false, Ok(41)), (true, Err(7))] {
                let turn = control.begin();
                let work = turn.turn().app();
                let _share = work.share::<{ schedule::LIMIT }>();
                let entered = Cell::new(0);
                let mapped = Cell::new(0);
                let retained = Rc::new(());
                let mut lexical = pin!(Task::new(lexical_scope(
                    failed,
                    &entered,
                    Rc::clone(&retained),
                )));
                let mut fiber = pin!(Task::new(PollFn::admitted(|pass| {
                    let (outcome, _) = pass.poll(lexical.as_mut());
                    outcome.map(|outcome| {
                        mapped.set(mapped.get() + 1);
                        outcome.map(|()| 41)
                    })
                })));
                let outcome = Context::new(root.target(), work, driver).poll(fiber.as_mut());
                assert_eq!(outcome, Poll::Ready(expected));
                assert_eq!(mapped.get(), 1);
                assert_eq!(entered.get(), 2);
                assert_eq!(Rc::strong_count(&retained), 1);
                assert!(work.permit().is_none());
            }
            let turn = control.begin();
            let work = turn.turn().app();
            let _share = work.share::<{ schedule::LIMIT }>();
            let mut fiber = pin!(Task::new(Ready::new(7)));
            let mut borrowed = pin!(Task::new(fiber.as_mut()));
            let mut context = Context::new(root.target(), work, driver);
            assert_eq!(context.poll(borrowed.as_mut()), Poll::Ready(7));
        })
        .expect("native lifecycle");
}

#[test]
fn owned_retains_state() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|session, (), _| {
            let (_, context, control) = session.split();
            let driver = context.context();
            for complete in [false, true] {
                let turn = control.begin();
                let work = turn.turn().app();
                let share = work.share::<{ schedule::LIMIT }>();
                let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
                let polls = Cell::new(0);
                let drops = Cell::new(0);
                {
                    let mut task = pin!(Task::new(OwnedOnce {
                        polls: &polls,
                        drops: &drops,
                        pending: true,
                        value: 41,
                    }));
                    let mut context = Context::new(root.target(), work, driver);
                    assert_eq!(context.poll(task.as_mut()), Poll::Pending);
                    assert_eq!((polls.get(), drops.get()), (1, 0));
                    if complete {
                        drop(share);
                        assert_eq!(context.poll(task.as_mut()), Poll::Ready(41));
                        assert_eq!((polls.get(), drops.get()), (2, 1));
                        assert_eq!(context.poll(task.as_mut()), Poll::Pending);
                        assert_eq!((polls.get(), drops.get()), (2, 1));
                    } else {
                        assert!(matches!(
                            context.try_poll(task.as_mut()),
                            PollResult::Exhausted
                        ));
                        assert_eq!((polls.get(), drops.get()), (1, 0));
                    }
                }
                assert_eq!(drops.get(), 1);
            }
        })
        .expect("native lifecycle");
}

#[test]
fn selected_children_retire() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|session, (), _| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
            let work = turn.turn().app();
            let before = work.remaining();
            let mut cx = Context::new(root.target(), work, driver);
            let ready = Cell::new(false);
            let capture = Capture::default();
            let mut future = pin!(slot::Sum::<slot::Leaf<_>>::new::<()>(Child {
                child: CaptureReady {
                    state: &capture,
                    ready: &ready,
                    output: 7,
                },
                metadata: 11,
            }));
            for expected in [Poll::Pending, Poll::Ready((7, 11))] {
                ready.set(expected.is_ready());
                let admit = cx.admitted(work.permit().expect("future credit"));
                let selected = future.as_mut().select().expect("live future");
                assert_eq!(admit.invoke(selected), expected);
                assert_eq!(capture.drops.get(), usize::from(expected.is_ready()));
            }

            let state = State::default();
            let mut stream = pin!(slot::Sum::<slot::Leaf<_>>::new::<()>(Child {
                child: Producer::new(&state, true, 5),
                metadata: 8,
            }));
            let admit = cx.admitted(work.permit().expect("stream credit"));
            let selected = stream.as_mut().select().expect("live stream");
            assert!(admit.advance(selected).is_pending());
            let admit = cx.admitted(work.permit().expect("item credit"));
            let selected = stream.as_mut().select().expect("pending stream");
            let Poll::Ready(ControlFlow::Continue((Ok(item), mut selected))) =
                admit.advance(selected)
            else {
                unreachable!("item")
            };
            *selected.value().metadata_mut() -= item;
            assert_eq!(state.drops.get(), 0);
            let admit = cx.admitted(work.permit().expect("end credit"));
            assert!(matches!(
                admit.advance(selected),
                Poll::Ready(ControlFlow::Break(3))
            ));
            assert_eq!(state.drops.get(), 1);
            assert_eq!(work.remaining(), before - 6);
        })
        .expect("native lifecycle");
}

#[test]
fn stream_retires_once() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|session, (), _| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
            let state = State::default();
            {
                let mut stream = pin!(Task::new(Producer::new(&state, true, 7)));
                for (expected, count, dropped) in [
                    (Poll::Pending, 1, 0),
                    (Poll::Ready(Some(Ok(7))), 2, 0),
                    (Poll::Ready(None), 3, 1),
                    (Poll::Ready(None), 3, 1),
                ] {
                    let mut parent = pin!(Task::new(PollFn::admitted(|mut admit| {
                        let original = ptr::from_ref(admit.context());
                        let (poll, context) = admit.poll_next(stream.as_mut());
                        assert!(ptr::eq(original, context));
                        Poll::Ready(poll)
                    })));
                    {
                        let work = turn.turn().app();
                        let _share = work.share::<{ schedule::LIMIT }>();
                        let result = {
                            let mut context = Context::new(root.target(), work, &mut *driver);
                            context.poll(parent.as_mut())
                        };
                        assert_eq!(result, Poll::Ready(expected));
                        assert_eq!(work.remaining(), 0);
                    }
                    assert_eq!((state.polls.get(), state.drops.get()), (count, dropped));
                }
            }
            assert_eq!(state.drops.get(), 1);
        })
        .expect("native lifecycle");
}

#[test]
fn nested_completion() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|session, (), _| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
            let state = Capture::default();
            let right = Cell::new(0);
            let pending = Probe {
                polls: &right,
                ready: &Cell::new(None::<()>),
            };
            let leaf = CaptureReady {
                state: &state,
                ready: &Cell::new(true),
                output: 7,
            };
            let mut fiber = pin!(Task::new(nested(nested(nested(nested(
                dope_fiber::fiber!('_ => async move {
                    Race::new(leaf, pending).await
                })
            ))))));
            let work = turn.turn().app();
            let share = work.share::<{ schedule::LIMIT }>();
            let mut context = Context::new(root.target(), work, driver);
            assert!(matches!(
                context.poll(fiber.as_mut()),
                Poll::Ready(Either::Left(7))
            ));
            assert_eq!(state.drops.get(), 1);
            assert!(work.permit().is_none());
            assert!(matches!(
                context.try_poll(fiber.as_mut()),
                PollResult::Polled(Poll::Pending)
            ));
            drop(share);
            assert_eq!(work.remaining(), schedule::LIMIT - 1);
            assert_eq!(state.polls.get(), 1);
            assert_eq!(state.drops.get(), 1);
            assert_eq!(right.get(), 0);
        })
        .expect("native lifecycle");
}

#[test]
fn pending_order() {
    for (join, expected) in [(false, (2, 1)), (true, (1, 2))] {
        let left = Cell::new(0);
        let right = Cell::new(0);
        Executor((), Config::for_profile::<Throughput>())
            .try_clean::<()>(|session, (), _| {
                let (_, context, control) = session.split();
                let turn = control.begin();
                let driver = context.context();
                let ready = Cell::new(None::<()>);
                let [a, b] = [&left, &right].map(|polls| Probe {
                    polls,
                    ready: &ready,
                });
                if join {
                    let task = pin!(Task::new(Join::new(a, b)));
                    poll_twice(task, turn.turn(), driver);
                } else {
                    let task = pin!(Task::new(Race::new(a, b)));
                    Tracker::no_alloc(|| poll_twice(task, turn.turn(), driver));
                }
            })
            .expect("native lifecycle");

        assert_eq!((left.get(), right.get()), expected);
    }
}

#[test]
fn race_resumes_skipped() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|scope, (), _| {
            {
                let (_, context, control) = scope.split();
                let root = Harness::try_root(context.driver_ref()).expect("ready slot");
                let driver = context.context();
                let left = Cell::new(0);
                let right = Cell::new(0);
                let pending = Cell::new(None::<usize>);
                let ready = Cell::new(Some(1_usize));
                let mut race = pin!(Task::new(Race::new(
                    Probe {
                        polls: &left,
                        ready: &pending,
                    },
                    Probe {
                        polls: &right,
                        ready: &ready,
                    },
                )));
                for resumed in [false, true] {
                    let turn = control.begin();
                    if resumed {
                        assert!(matches!(root.take(), schedule::ready::Readiness::Ready));
                    }
                    let work = turn.turn().app();
                    let _share = work.share::<{ schedule::LIMIT }>();
                    let poll = Context::new(root.target(), work, driver).try_poll(race.as_mut());
                    if resumed {
                        assert!(matches!(
                            poll,
                            PollResult::Polled(Poll::Ready(Either::Right(1)))
                        ));
                    } else {
                        assert!(matches!(poll, PollResult::Polled(Poll::Pending)));
                    }
                    assert_eq!((left.get(), right.get()), (1, usize::from(resumed)));
                }
            };
        })
        .expect("native lifecycle");
}

#[test]
fn nested_race_restores() {
    let recv = Cell::new(0);
    let tick = Cell::new(0);
    let back = Cell::new(0);
    let ready = Cell::new(None);
    let pending = Cell::new(None::<usize>);

    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|session, (), _| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
            let mut race = pin!(Task::new(Race::new(
                Race::new(
                    Probe {
                        polls: &recv,
                        ready: &ready,
                    },
                    Probe {
                        polls: &tick,
                        ready: &pending,
                    },
                ),
                Probe {
                    polls: &back,
                    ready: &pending,
                },
            )));

            {
                let mut context = Context::new(root.target(), turn.turn().app(), &mut *driver);
                assert!(matches!(
                    context.try_poll(race.as_mut()),
                    PollResult::Polled(Poll::Pending)
                ));
                assert_eq!((recv.get(), tick.get(), back.get()), (1, 1, 1));

                ready.set(Some(1_usize));
                assert!(matches!(
                    context.try_poll(race.as_mut()),
                    PollResult::Polled(Poll::Ready(Either::Left(Either::Left(1))))
                ));
                assert_eq!((recv.get(), tick.get(), back.get()), (2, 1, 1));
            };
        })
        .expect("native lifecycle");
}

#[test]
fn join_retains_completion() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|session, (), _| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
            let released = Rc::new(Cell::new(0));
            let state = Capture::default();
            let ready = Cell::new(false);
            {
                let mut join = pin!(Task::new(Join::new(
                    Ready::new(DropOutput {
                        drops: Rc::clone(&released),
                    }),
                    CaptureReady {
                        state: &state,
                        ready: &ready,
                        output: 9,
                    },
                )));
                let before = turn.turn().app().remaining();
                {
                    let mut context = Context::new(root.target(), turn.turn().app(), driver);
                    assert!(context.poll(join.as_mut()).is_pending());
                    assert_eq!(turn.turn().app().remaining(), before - 2);
                    assert_eq!(
                        (state.polls.get(), state.drops.get(), released.get()),
                        (1, 0, 0)
                    );
                    ready.set(true);
                    let Poll::Ready((output, value)) = context.poll(join.as_mut()) else {
                        panic!("joined output");
                    };
                    assert_eq!(value, 9);
                    assert_eq!(turn.turn().app().remaining(), before - 3);
                    assert_eq!(
                        (state.polls.get(), state.drops.get(), released.get()),
                        (2, 1, 0)
                    );
                    drop(output);
                };
            }
            assert_eq!((state.drops.get(), released.get()), (1, 1));
        })
        .expect("native lifecycle");
}
