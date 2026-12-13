use dope_core::driver::schedule::{self, clock};
use dope_fiber::task::{PollFn, Task, context::Context, time::sleep::Sleep};
use dope_test::{harness::Executor, setup::profile, turn::Harness};
use std::{pin::pin, task::Poll, time::Duration};

#[test]
fn sleep_admission() {
    Executor((), profile::Datagram::timers::<1>())
        .try_clean::<()>(|scope, (), _| {
            let (_, context, control) = scope.split();
            let work = control.begin().turn().app();
            let driver = context.context();
            let core = driver.driver_ref();
            let root = Harness::try_root(core).expect("ready slot");
            let sleep = Sleep::new(core.timer(), Duration::ZERO).expect("timer slot");
            let mut fiber = pin!(Task::new(sleep));
            let _share = work.share::<{ schedule::LIMIT }>();
            let mut context = Context::new(root.target(), work, driver);
            for result in [Poll::Ready(()), Poll::Pending] {
                assert_eq!(context.poll(fiber.as_mut()), result);
            }
        })
        .expect("native lifecycle");
}

#[test]
fn until_preserves_origin() {
    Executor((), profile::Datagram::timers::<2>())
        .try_clean::<()>(|scope, (), _| {
            let (_, driver, schedule) = scope.split();
            let driver = driver.context();
            let core = driver.driver_ref();
            let start = core
                .clock()
                .now()
                .try_add(Duration::from_secs(86_400))
                .expect("manual origin");
            let deadline = start.try_add(Duration::from_millis(19)).expect("deadline");
            let root = Harness::try_root(core).expect("ready slot");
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
                let work = schedule
                    .begin_at(clock::Sample::new(now.into_raw()))
                    .turn()
                    .app();
                let pair =
                    PollFn::new(|cx| Poll::Ready((until.poll_sleep(cx), relative.poll_sleep(cx))));
                let _share = work.share::<{ schedule::LIMIT }>();
                let mut context = Context::new(root.target(), work, &mut *driver);
                assert_eq!(context.poll(pin!(Task::new(pair))), Poll::Ready(expected));
            }
        })
        .expect("native lifecycle");
}
