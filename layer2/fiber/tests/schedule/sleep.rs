use dope_core::driver::schedule::{self, app::PollResult, clock};
use dope_fiber::task::{Task, context::Context, time::sleep::Sleep};
use dope_test::{harness::Executor, setup::profile, turn::Harness};
use std::{pin::pin, task::Poll, time::Duration};

#[test]
fn sleep_from_first_poll() {
    Executor((), profile::Datagram::timers::<1>())
        .try_clean::<()>(|scope, (), _| {
            let (_, driver, schedule) = scope.split();
            let driver = driver.context();
            let core = driver.driver_ref();
            let root = Harness::try_root(core).expect("ready slot");
            let timer = core.timer();
            {
                let work = schedule.begin().turn().app();
                let _share = work.share::<{ schedule::LIMIT }>();
                let mut context = Context::new(root.target(), work, driver);
                let sleep = Sleep::new(timer, Duration::ZERO).expect("timer slot");
                let mut fiber = pin!(Task::new(sleep));
                assert_eq!(context.poll(fiber.as_mut()), Poll::Ready(()));
                assert!(matches!(
                    context.try_poll(fiber.as_mut()),
                    PollResult::Polled(Poll::Pending)
                ));
            }
            let start = core
                .clock()
                .now()
                .try_add(Duration::from_secs(86_400))
                .expect("manual origin")
                .into_raw();
            let sleep = Sleep::new(timer, Duration::from_millis(10)).expect("relative timer");
            let mut fiber = pin!(Task::new(sleep));
            for (millis, expected) in [
                (0, Poll::Pending),
                (10, Poll::Ready(())),
                (19, Poll::Pending),
            ] {
                let now = start + Duration::from_millis(millis);
                let work = schedule.begin_at(clock::Sample::new(now)).turn().app();
                let _share = work.share::<{ schedule::LIMIT }>();
                let mut context = Context::new(root.target(), work, driver);
                assert_eq!(context.poll(fiber.as_mut()), expected);
            }
        })
        .expect("native lifecycle");
}
