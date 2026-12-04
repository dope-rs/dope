use dope::core::driver::settings::{Config, Schedule};
use dope::core::executor::Build as _;
use dope::manifold::timing::Throughput;
use dope_test::reclaim::Events;
use o3::base::num::Epoch;
use std::{pin::pin, task::Poll, time::Duration};

use dope::core::driver::{
    route::{KeyTag, indices::SlotIndex},
    schedule::{self, clock::Sample},
    settings::demands::slots::Slots,
};
use dope::core::executor::task::{PollFn, Task, context::Context, time::sleep::Sleep};

pub mod common;

#[test]
fn sleep_admission() {
    let mut reports = Events::default();
    ().run(
        {
            let config = Config::for_profile::<Throughput>();
            config.set_schedule(Schedule::fixed::<0, 0>().resolve(Schedule::new(
                config.schedule().ready(),
                Slots::fixed::<1>(),
            )))
        },
        (),
        (),
        &mut reports,
        |(), _, scope| {
            let (_, context, control) = scope.split();
            let turn = control.begin();
            let driver = context.context();
            let core = driver.driver_ref();
            let root = core
                .ready()
                .make_slot(
                    core.targets::<KeyTag<0>>()
                        .bind(SlotIndex::ZERO, Epoch::INITIAL)
                        .dispatch(),
                )
                .expect("ready slot");
            let mut sleep = Sleep::new(core.timer(), Duration::ZERO).expect("timer slot");
            let mut fiber = pin!(Task::new(PollFn::new(|context| {
                let ready = sleep.poll_sleep(&mut *context);
                assert_eq!(sleep.poll_sleep(context), Poll::Pending);
                ready
            })));
            {
                let work = turn.turn().app();
                let _share = work.share::<{ schedule::LIMIT }>();
                let mut context = Context::new(root.target(), work, driver);
                assert_eq!(context.poll(fiber.as_mut()), Poll::Ready(()));
            }
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}

#[test]
fn until_preserves_origin() {
    let mut reports = Events::default();
    ().run(
        {
            let config = Config::for_profile::<Throughput>();
            config.set_schedule(Schedule::fixed::<0, 0>().resolve(Schedule::new(
                config.schedule().ready(),
                Slots::fixed::<2>(),
            )))
        },
        (),
        (),
        &mut reports,
        |(), _, scope| {
            let (_, driver, schedule) = scope.split();
            let driver = driver.context();
            let core = driver.driver_ref();
            let start = core
                .clock()
                .now()
                .try_add(Duration::from_secs(86_400))
                .expect("manual origin");
            let deadline = start.try_add(Duration::from_millis(19)).expect("deadline");
            let root = core
                .ready()
                .make_slot(
                    core.targets::<KeyTag<0>>()
                        .bind(SlotIndex::ZERO, Epoch::INITIAL)
                        .dispatch(),
                )
                .expect("ready slot");
            let mut until = Sleep::until(core.timer(), deadline).expect("absolute timer");
            let mut relative =
                Sleep::new(core.timer(), Duration::from_millis(10)).expect("relative timer");
            for (millis, expected) in [
                (0, (Poll::Pending, Poll::Pending)),
                (10, (Poll::Pending, Poll::Ready(()))),
                (19, (Poll::Ready(()), Poll::Pending)),
            ] {
                let now = start
                    .try_add(Duration::from_millis(millis))
                    .expect("turn time");
                let turn = schedule.begin_at(Sample::new(now.into_raw()));
                let mut fiber = pin!(Task::new(PollFn::new(|context| {
                    Poll::Ready((
                        until.poll_sleep(&mut *context),
                        relative.poll_sleep(context),
                    ))
                })));
                {
                    let work = turn.turn().app();
                    let _share = work.share::<{ schedule::LIMIT }>();
                    let mut context = Context::new(root.target(), work, &mut *driver);
                    assert_eq!(context.poll(fiber.as_mut()), Poll::Ready(expected));
                }
            }
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}
