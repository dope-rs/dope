use dope_test::reclaim::Events;
use std::{pin::pin, task::Poll, time::Duration};

use dope_core::driver::{
    life::{creation::Attempt, domain},
    route::{Epoch, KeyTag, indices::SlotIndex},
    schedule::{self, ready},
    settings::{self, demands, demands::slots::Slots},
};
use dope_core::executor::{self, session::Completion};
use dope_fiber::{
    abi::{Pending, Ready, Task},
    context::{Context, PollResult},
    task::time::sleep,
};
use dope_test::{
    alloc::Tracker,
    fibers::{Harness, Run, Yield},
    harness::{observe::Trace, signals::Gate},
    scope::{self, Driver, Error},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn one_credit_progress() {
    let mut reports = Events::default();
    Driver::new(settings::Config::default()).with_scope(
        |scope| {
            {
                let (_, context, control) = scope.split();
                let core = context.driver_ref();
                let root = core
                    .ready()
                    .make_slot(
                        core.targets::<KeyTag<0>>()
                            .bind(SlotIndex::ZERO, Epoch::INITIAL)
                            .dispatch(),
                    )
                    .expect("ready slot");
                let driver = context.context();
                {
                    let turn = control.begin();
                    let mut fiber = pin!(Task::new(Yield::new()));
                    let (poll, alloc) = Tracker::usage(|| {
                        let mut context =
                            Context::new(root.target(), turn.turn().app(), &mut *driver);
                        context.try_poll(fiber.as_mut())
                    });
                    assert!(matches!(poll, PollResult::Polled(Poll::Pending)));
                    assert_eq!(alloc, (0, 0));
                    assert!(matches!(root.take(), ready::Readiness::Ready));
                    assert!(!core.ready().has_ready());
                }
                let harness = Harness::new(Duration::ZERO);
                let mut ready = pin!(Task::new(harness.within(harness.poll_once(Ready::new(7)))));
                {
                    let turn = control.begin();
                    let output = {
                        let work = turn.turn().app();
                        let _share = work.share::<{ schedule::LIMIT }>();
                        let mut context = Context::new(root.target(), work, &mut *driver);
                        context.poll(ready.as_mut())
                    };
                    assert_eq!(output, Poll::Ready(Ok(Some(Some(7)))));
                }

                let mut deadline = pin!(Task::new(harness.within(Pending::<()>::new())));
                for expected in [Poll::Pending, Poll::Ready(Ok(None))] {
                    let turn = control.begin();
                    let output = {
                        let work = turn.turn().app();
                        let _share = work.share::<{ schedule::LIMIT }>();
                        let mut context = Context::new(root.target(), work, &mut *driver);
                        context.poll(deadline.as_mut())
                    };
                    assert_eq!(output, expected);
                }
            };
        },
        &mut reports,
        |result| {
            result
                .as_ref()
                .map_err(Error::cause)
                .expect("driver lifecycle");
        },
    );
    assert!(
        reports.0.is_empty(),
        "unexpected reclaimed operations: {:?}",
        reports.0
    );
}

#[test]
fn reports_timer_errors() {
    for (timers, guard, expected) in [
        (
            Slots::fixed::<1>(),
            Duration::MAX,
            sleep::Error::Duration {
                actual: Duration::MAX,
            },
        ),
        (Slots::ZERO, Duration::from_secs(1), sleep::Error::Capacity),
    ] {
        let mut attempt = Attempt::new();
        let mut reports = Events::default();
        let config = settings::Config::default();
        let schedule = settings::Schedule::fixed::<0, 0>()
            .resolve(demands::Schedule::new(config.schedule().ready(), timers));
        let generation =
            executor::Build::try_build((), &mut attempt, config.set_schedule(schedule))
                .map_err(|error| format!("{:?}", error.kind()))
                .expect("executor");
        let mut teardown = domain::Teardown::default();
        let result = executor::enter(
            generation,
            &mut teardown,
            (),
            scope::Run::new(|_, mut scope| {
                let trace = Trace::<_, 16>::new();
                let mut finish = Completion::new();
                let done = scope.with_app(&mut finish, &trace, |app| {
                    let harness = Harness::new(guard);
                    assert!(matches!(
                        harness.try_run(app, Pending::<()>::new()),
                        Err(Run::Timer(actual)) if actual == expected
                    ));
                    let gate = Gate::new();
                    assert!(matches!(
                        harness.try_wait(app, &gate, 1),
                        Err(Run::Timer(actual)) if actual == expected
                    ));
                });
                assert!(matches!(done, Ok(())), "application drive and teardown");
                assert!(trace.values().is_ok(), "activation trace");
            }),
            &mut reports,
        );
        result
            .as_ref()
            .map_err(|error| error.cause())
            .expect("driver lifecycle");
        assert!(
            reports.0.is_empty(),
            "unexpected reclaimed operations: {:?}",
            reports.0
        );
    }
}
