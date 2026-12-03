use o3::base::num::Epoch;
use std::{pin::pin, task::Poll, time::Duration};

use dope_core::{
    driver::{
        route::{KeyTag, indices::SlotIndex},
        schedule::{self, ready},
        settings::{self, demands, demands::slots::Slots},
    },
    executor::{
        Build as _,
        session::Session,
        task::{
            PollFn, Ready, Task,
            context::{Context, PollResult},
            time::sleep,
        },
    },
};
use dope_test::{
    alloc::Tracker,
    fibers::{Harness, Run, Yield},
    harness::signals::Gate,
    reclaim::Events,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn one_credit_progress() {
    let mut reports = Events::default();
    ().run(
        settings::Config::default(),
        (),
        (),
        &mut reports,
        |(), _, scope| {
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
                    let mut context = Context::new(root.target(), turn.turn().app(), &mut *driver);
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

            let mut deadline = pin!(Task::new(
                harness.within(PollFn::new(|_| Poll::<()>::Pending))
            ));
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
        },
        |result| result.expect("driver lifecycle"),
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
        let mut reports = Events::default();
        let config = settings::Config::default();
        let schedule = settings::Schedule::fixed::<0, 0>()
            .resolve(demands::Schedule::new(config.schedule().ready(), timers));
        ().run(
            config.set_schedule(schedule),
            (),
            (),
            &mut reports,
            |(), _, core| {
                Session::run(core, (), |app| {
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
            },
            |result| result.expect("driver lifecycle"),
        );
        assert!(
            reports.0.is_empty(),
            "unexpected reclaimed operations: {:?}",
            reports.0
        );
    }
}
