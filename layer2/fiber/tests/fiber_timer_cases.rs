use dope::core::driver::settings::{Config, Schedule, demands::slots::Slots};
use dope::core::executor::task::time::{
    budget::{Budget, Elapsed},
    sleep::{Error, Sleep},
};
use dope::core::executor::{
    Build as _,
    session::Session,
    task::{PollFn, Ready, Task},
};
use dope::manifold::timing::Throughput;
use dope_test::harness::scenario;
use dope_test::reclaim::Events;

use crate::common::runtime::Empty;
pub mod common;

use std::{
    convert::Infallible,
    pin::pin,
    task::Poll,
    time::{Duration, Instant},
};

use dope::core::executor::task::time::{budget, clock::Clock};

#[test]
fn rejects_long_sleep() {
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
        |(), _, session| {
            let timer = session.driver_ref().timer();
            assert!(
                matches!(
                    Sleep::new(timer, Duration::MAX),
                    Err(Error::Duration {
                        actual: Duration::MAX
                    })
                ),
                "an unrepresentable deadline must be rejected"
            );
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}

#[test]
fn reuses_timer_slot() {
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
        |(), _, session| {
            let timer = session.driver_ref().timer();
            let done = Session::run_for(session, Empty, scenario::TIMEOUT, |app| {
                app.drive(dope_fiber::fiber!('_ => async move {
                    let started = Clock::now().await;
                    {
                        let first = Budget::try_new(
                            timer,
                            started,
                            Duration::from_secs(1),
                        );
                        assert!(first.is_ok(), "reserve the only timer slot");
                        assert!(matches!(
                            Budget::try_new(timer, started, Duration::from_secs(1)),
                            Err(budget::Error::Capacity(_))
                        ));
                        assert!(matches!(
                            Budget::try_new(timer, started, Duration::MAX),
                            Err(budget::Error::Range(_))
                        ));
                    }

                    let mut budget = (Budget::try_new(
                        timer,
                        started,
                        Duration::from_secs(60),
                    )).expect("reuse the released timer slot");
                    drop(budget.sleep(Duration::ZERO));
                    let first = budget.timeout(Ready::new(1_u8)).await;
                    assert!(matches!(first, Ok(1)));
                    PollFn::new(|context| {
                        let pending = budget.timeout(PollFn::new(|_| Poll::<Infallible>::Pending));
                        let mut task = pin!(Task::new(pending));
                        assert!(context.poll(task.as_mut()).is_pending());
                        assert!(timer.earliest().is_some());
                        Poll::Ready(())
                    })
                    .await;
                    assert!(timer.earliest().is_none());
                    let second = budget.timeout(Ready::new(2_u8)).await;
                    assert!(matches!(second, Ok(2)));
                }))
            });
            assert!(matches!(done, Ok(Ok(()))), "application drive and teardown");
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}

#[test]
fn checks_bound_first() {
    let mut reports = Events::default();

    ().run({
    let config = Config::for_profile::<Throughput>();
    config.set_schedule(Schedule::fixed::<0, 0>().resolve(
        Schedule::new(config.schedule().ready(), Slots::fixed::<1>())
    ))
    },
        (),
        (),
        &mut reports,
        |(), _, session| {
            let timer = session.driver_ref().timer();
            let done = Session::run_for(session, Empty, scenario::TIMEOUT, |app| {
                app.drive(dope_fiber::fiber!('_ => async move {
                    let started = Clock::now().await;
                    {
                        let mut budget = (Budget::try_new(timer, started, Duration::ZERO)).expect("reserve timer slot");
                        assert_eq!(
                            budget.limit(started, Duration::ZERO).checkpoint().check(),
                            Err(Elapsed::Budget),
                        );
                        assert_eq!(
                            budget.scope(started, Duration::MAX).checkpoint().check(),
                            Err(Elapsed::Budget),
                        );
                        let expired_timeout = budget.timeout(Ready::new(7_u8)).await;
                        assert!(matches!(expired_timeout, Err(Elapsed::Budget)));
                        for duration in [Duration::ZERO, Duration::MAX] {
                            let expired_sleep = budget.sleep(duration).await;
                            assert!(matches!(expired_sleep, Err(Elapsed::Budget)));
                        }
                    }

                    let mut budget = (Budget::try_new(
                        timer,
                        Clock::now().await,
                        Duration::from_secs(1),
                    )).expect("reserve timer slot");
                    {
                        let mut limited = budget.limit(Clock::now().await, Duration::ZERO);
                        let limited_timeout =
                            limited.timeout(PollFn::new(|_| Poll::<Infallible>::Pending)).await;
                        assert!(matches!(limited_timeout, Err(Elapsed::Limit)));
                        for duration in [Duration::ZERO, Duration::MAX] {
                            let limited_sleep = limited.sleep(duration).await;
                            assert!(matches!(limited_sleep, Err(Elapsed::Limit)));
                        }
                    }
                    let active_timeout = budget.timeout(Ready::new(9_u8)).await;
                    assert!(matches!(active_timeout, Ok(9)));
                    let unlimited_timeout = budget
                        .timeout_for(Duration::MAX, Ready::new(10_u8))
                        .await;
                    assert!(matches!(unlimited_timeout, Ok(10)));
                    let active_sleep = budget.sleep(Duration::ZERO).await;
                    assert!(matches!(active_sleep, Ok(())));
                    let limited_timeout = budget
                        .timeout_for(Duration::ZERO, PollFn::new(|_| Poll::<Infallible>::Pending))
                        .await;
                    assert!(matches!(limited_timeout, Err(Elapsed::Limit)));
                }))
            });
            assert!(matches!(done, Ok(Ok(()))), "application drive and teardown");
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}

#[test]
fn checks_ready_child_time() {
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
        |(), _, session| {
            let done = Session::run_for(session, Empty, scenario::TIMEOUT, |app| {
                app.drive(PollFn::new(|context| {
                    let driver = context.driver();
                    let now = driver.driver_ref().clock().now();
                    let timer = driver.driver_ref().timer();
                    let mut budget = Budget::try_new(timer, now, Duration::from_secs(60))
                        .expect("reserve the only timer slot");
                    let mut scope = budget.scope(now, Duration::from_nanos(1));
                    let check = scope.checkpoint();
                    let child = PollFn::new(move |_| {
                        let started = Instant::now();
                        loop {
                            if let Err(elapsed) = check.check() {
                                break Poll::Ready(Err::<(), _>(elapsed));
                            }
                            assert!(
                                started.elapsed() < Duration::from_secs(1),
                                "deadline check did not expire"
                            );
                        }
                    });
                    let mut timeout = pin!(Task::new(scope.timeout(child)));
                    assert!(matches!(
                        context.poll(timeout.as_mut()),
                        Poll::Ready(Ok(Err(Elapsed::Limit)))
                    ));
                    Poll::Ready(())
                }))
            });
            assert!(matches!(done, Ok(Ok(()))), "application drive and teardown");
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}
