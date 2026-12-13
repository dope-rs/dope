use std::{
    convert::Infallible,
    pin::pin,
    task::Poll,
    time::{Duration, Instant},
};

use dope::{
    core::{
        driver::{
            schedule::clock::timer::delay::Error,
            settings::{Config, Schedule, demands::slots::Slots},
        },
        executor::session::PROPAGATE,
    },
    manifold::timing::Throughput,
};
use dope_fiber::{
    session::Drive as _,
    task::{
        PollFn, Ready, Task,
        time::{
            budget::{self, Budget, Elapsed},
            clock::Clock,
            sleep::Sleep,
        },
    },
};
use dope_test::harness::{Executor, scenario::TIMEOUT};

pub mod common;

#[test]
fn timer_budget() {
    const SECOND: Duration = Duration::from_secs(1);
    const MINUTE: Duration = Duration::from_secs(60);
    let config = Config::for_profile::<Throughput>();
    let schedule = Schedule::new(config.schedule().ready(), Slots::fixed::<1>());
    Executor((), config.set_schedule(Schedule::fixed::<0, 0>().resolve(schedule)))
        .try_clean::<()>(|session, (), _| {
            let timer = session.driver_ref().timer();
            assert!(matches!(
                Sleep::new(timer, Duration::MAX),
                Err(Error::Duration { actual: Duration::MAX })
            ));
            let root = dope_fiber::fiber!('_ => async move {
                let started = Clock::now().await;
                let first = Budget::try_new(timer, started, SECOND).expect("reserve timer");
                assert!(matches!(
                    Budget::try_new(timer, started, SECOND),
                    Err(budget::Error::Capacity(_))
                ));
                assert!(matches!(
                    Budget::try_new(timer, started, Duration::MAX),
                    Err(budget::Error::Range(_))
                ));
                drop(first);

                let mut budget = Budget::try_new(timer, started, MINUTE).expect("reuse timer");
                drop(budget.sleep(Duration::ZERO));
                assert_eq!(budget.timeout(Ready::new(1_u8)).await, Ok(1));
                PollFn::new(|context| {
                    let pending = budget.timeout(PollFn::new(|_| Poll::<Infallible>::Pending));
                    let mut task = pin!(Task::new(pending));
                    assert!(context.poll(task.as_mut()).is_pending());
                    assert!(timer.earliest().is_some());
                    Poll::Ready(())
                }).await;
                assert!(timer.earliest().is_none());
                let created = Clock::now().await;
                let second = budget.timeout_for(SECOND, PollFn::new(|context| {
                    let now = context.driver().driver_ref().clock().now();
                    assert_eq!(timer.earliest(), Some(now.try_add(SECOND).expect("deadline")));
                    Poll::Ready(2_u8)
                }));
                while Clock::now().await == created {
                    common::poll::Yield::new().await;
                }
                assert_eq!(second.await, Ok(2));
                drop(budget);

                let now = Clock::now().await;
                let mut expired = Budget::try_new(timer, now, Duration::ZERO).expect("zero budget");
                assert_eq!(expired.limit(now, Duration::ZERO).checkpoint().check(), Err(Elapsed::Budget));
                assert_eq!(expired.scope(now, Duration::MAX).checkpoint().check(), Err(Elapsed::Budget));
                assert_eq!(expired.timeout(Ready::new(7_u8)).await, Err(Elapsed::Budget));
                for delay in [Duration::ZERO, Duration::MAX] {
                    assert_eq!(expired.sleep(delay).await, Err(Elapsed::Budget));
                }
                drop(expired);

                let mut live = Budget::try_new(timer, Clock::now().await, SECOND).expect("live budget");
                {
                    let mut scope = live.limit(Clock::now().await, Duration::ZERO);
                    let pending = PollFn::new(|_| Poll::<Infallible>::Pending);
                    assert_eq!(scope.timeout(pending).await, Err(Elapsed::Limit));
                    for delay in [Duration::ZERO, Duration::MAX] {
                        assert_eq!(scope.sleep(delay).await, Err(Elapsed::Limit));
                    }
                }
                assert_eq!(live.timeout(Ready::new(9_u8)).await, Ok(9));
                assert_eq!(live.timeout_for(Duration::MAX, Ready::new(10_u8)).await, Ok(10));
                assert_eq!(live.sleep(Duration::ZERO).await, Ok(()));
                let pending = PollFn::new(|_| Poll::<Infallible>::Pending);
                assert_eq!(live.timeout_for(Duration::ZERO, pending).await, Err(Elapsed::Limit));
                drop(live);

                PollFn::new(|context| {
                    let now = context.driver().driver_ref().clock().now();
                    let mut budget = Budget::try_new(timer, now, MINUTE).expect("timer");
                    let mut scope = budget.scope(now, Duration::from_nanos(1));
                    let check = scope.checkpoint();
                    let child = PollFn::new(move |_| {
                        let started = Instant::now();
                        loop {
                            if let Err(elapsed) = check.check() {
                                break Poll::Ready(Err::<(), _>(elapsed));
                            }
                            assert!(started.elapsed() < SECOND, "deadline check did not expire");
                        }
                    });
                    let mut timeout = pin!(Task::new(scope.timeout(child)));
                    assert_eq!(context.poll(timeout.as_mut()), Poll::Ready(Ok(Err(Elapsed::Limit))));
                    Poll::Ready(())
                }).await;
            });
            let done = PROPAGATE.run(session, (), TIMEOUT, |app| app.drive((), root));
            assert!(matches!(done, Ok(Ok(()))), "application drive and teardown");
        })
        .expect("native lifecycle");
}
