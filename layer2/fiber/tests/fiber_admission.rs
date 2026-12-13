pub mod common;
use crate::common::poll::Probe as _;
use crate::common::poll::Yield;
use std::{pin::pin, task::Poll, time::Duration};

use dope_core::{
    driver::{
        schedule::{self, app::PollResult, clock::timer::delay, ready},
        settings::{self, demands::slots::Slots},
    },
    executor::session::PROPAGATE,
};
use dope_fiber::task::{PollFn, Ready, Task, context::Context};
use dope_test::harness::Executor;
use dope_test::{
    alloc::Tracker,
    harness::signals::Gate,
    turn::{Harness, Run},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn one_credit_progress() {
    Executor((), settings::Config::default())
        .try_clean::<()>(|scope, (), _| {
            let (_, context, control) = scope.split();
            let core = context.driver_ref();
            let root = Harness::try_root(core).expect("ready slot");
            let driver = context.context();
            {
                let turn = control.begin();
                let mut fiber = pin!(Task::new(Yield::new()));
                let poll = Tracker::no_alloc(|| {
                    let mut context = Context::new(root.target(), turn.turn().app(), &mut *driver);
                    context.try_poll(fiber.as_mut())
                });
                assert!(matches!(poll, PollResult::Polled(Poll::Pending)));
                assert!(matches!(root.take(), ready::Readiness::Ready));
                assert!(!core.ready().has_ready());
            }
            let harness = Harness::new(Duration::ZERO);
            let mut ready = pin!(Task::new(harness.within(harness.poll_once(Ready::new(7)))));
            {
                let turn = control.begin();
                let work = turn.turn().app();
                let _share = work.share::<{ schedule::LIMIT }>();
                let output = Context::new(root.target(), work, driver).poll(ready.as_mut());
                assert_eq!(output, Poll::Ready(Ok(Some(Some(7)))));
            }

            let mut deadline = pin!(Task::new(
                harness.within(PollFn::new(|_| Poll::<()>::Pending))
            ));
            for expected in [Poll::Pending, Poll::Ready(Ok(None))] {
                let turn = control.begin();
                let work = turn.turn().app();
                let _share = work.share::<{ schedule::LIMIT }>();
                let output = Context::new(root.target(), work, driver).poll(deadline.as_mut());
                assert_eq!(output, expected);
            }
        })
        .expect("driver lifecycle");
}

#[test]
fn spends_grant_once() {
    use crate::common::schedule::tasks::fixtures::{Capture, CaptureReady};
    use dope_fiber::task::future::Scope;
    use std::{cell::Cell, future::poll_fn};

    Executor((), settings::Config::default())
        .try_clean::<()>(|scope, (), _| {
            let (_, context, control) = scope.split();
            let root = Harness::try_root(context.driver_ref()).expect("ready slot");
            let driver = context.context();
            for prefix in [false, true] {
                for (spare, cancel) in [(0, false), (0, true), (1, false), (1, true)] {
                    let state = Capture::default();
                    let ready = &Cell::new(false);
                    let leaf = CaptureReady {
                        state: &state,
                        ready,
                        output: 7,
                    };
                    let body = Scope::adapt::<1, _, _>(async move |mut token, [grant]| {
                        if prefix {
                            Scope::child(Ready::new(()), &mut token, None).await;
                        }
                        let mut child = pin!(Scope::child(leaf, &mut token, Some(grant)));
                        let mut first = true;
                        poll_fn(|cx| {
                            if first {
                                first = false;
                                assert_eq!(child.as_mut().poll(cx), Poll::Pending);
                                ready.set(!cancel);
                            }
                            child.as_mut().poll(cx)
                        })
                        .await
                    });
                    {
                        let mut task = pin!(Task::new(body));
                        let work = control.begin().turn().app();
                        let share = work.share::<{ schedule::LIMIT / 2 }>();
                        if spare == 0 {
                            let _permit = work.permit().expect("reserve one credit");
                        }
                        assert_eq!(work.remaining(), 1 + spare);
                        let result = Context::new(root.target(), work, driver).poll(task.as_mut());
                        let done = spare == 1 && !cancel;
                        assert_eq!(result, if done { Poll::Ready(7) } else { Poll::Pending });
                        assert_eq!(state.polls.get(), 1 + spare);
                        assert_eq!(state.drops.get(), usize::from(done));
                        assert_eq!(work.remaining(), 0);
                        assert_eq!(root.take() == ready::Readiness::Ready, spare == 0);
                        drop(share);
                        if spare == 0 && !cancel {
                            let work = control.begin().turn().app();
                            let _share = work.share::<{ schedule::LIMIT }>();
                            let mut cx = Context::new(root.target(), work, driver);
                            assert_eq!(cx.poll(task.as_mut()), Poll::Ready(7));
                            assert_eq!(state.polls.get(), 2);
                            assert_eq!(work.remaining(), 0);
                        }
                    }
                    assert_eq!(state.drops.get(), 1);
                }
            }
        })
        .expect("driver lifecycle");
}

#[test]
fn reports_timer_errors() {
    for (timers, guard, expected) in [
        (
            Slots::fixed::<1>(),
            Duration::MAX,
            delay::Error::Duration {
                actual: Duration::MAX,
            },
        ),
        (Slots::ZERO, Duration::from_secs(1), delay::Error::Capacity),
    ] {
        let config = settings::Config::default();
        let schedule = settings::Schedule::fixed::<0, 0>()
            .resolve(settings::Schedule::new(config.schedule().ready(), timers));
        Executor((), config.set_schedule(schedule))
            .try_clean::<()>(|core, (), _| {
                PROPAGATE
                    .run(core, (), (), |app| {
                        let harness = Harness::new(guard);
                        assert!(matches!(
                            harness.try_run(app, PollFn::new(|_| Poll::<()>::Pending)),
                            Err(Run::Timer(actual)) if actual == expected
                        ));
                        let gate = Gate::new();
                        assert!(matches!(
                            harness.try_wait(app, &gate, 1),
                            Err(Run::Timer(actual)) if actual == expected
                        ));
                    })
                    .expect("application drive and teardown");
            })
            .expect("driver lifecycle");
    }
}

#[test]
fn ready_during_shutdown() {
    use dope::runtime::shutdown;
    use dope_core::executor::session::OBSERVE;
    use dope_fiber::session::Drive as _;
    use std::ops::ControlFlow;

    for observe in [false, true] {
        let (source, trigger) = shutdown::Pair::new().expect("shutdown pair").split();
        Executor(source, settings::Config::default())
            .try_clean::<()>(|core, (), _| {
                trigger.fire().expect("shutdown");
                {
                    let (_, driver, schedule) = core.split();
                    let mut turn = schedule.begin();
                    driver
                        .wait(turn.reactor(), Some(Duration::from_secs(1)))
                        .expect("pending shutdown");
                }
                let ((), cleanup) = OBSERVE
                    .run(core, (), (), |app| {
                        let root = Ready::new(Err::<(), _>(19));
                        if observe {
                            assert!(matches!(
                                app.drive_until((), app.bind(root)),
                                Ok(ControlFlow::Break(Err(19)))
                            ));
                        } else {
                            assert_eq!(app.drive((), root).expect("root output"), Err(19));
                        }
                        let _request = app.run(()).expect("pending shutdown");
                    })
                    .expect("session");
                assert!(cleanup.is_none());
            })
            .expect("generation");
    }
}
