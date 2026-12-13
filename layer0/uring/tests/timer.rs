use dope_sys::{
    Timer as _,
    thread::{Join, Thread, timer::Error},
};
use dope_uring::Backend;
use o3::base::time::Positive;

pub mod common;

use common::ring::seccomp::Filter;

#[test]
fn rejects_range() {
    let input = Positive::from_secs::<{ u64::MAX }>();
    assert!(matches!(
        <Backend as Thread>::Timer::try_new(input),
        Err(Error::Range { deadline }) if deadline == input
    ));
}

#[test]
fn retains_handle() {
    let timer = <Backend as Thread>::Timer::try_new(Positive::from_secs::<3600>())
        .expect("kernel watchdog creation");
    timer.try_refresh().expect("kernel watchdog refresh");
    timer.try_disarm().expect("kernel watchdog disarm");
    timer.try_refresh().expect("kernel watchdog rearm");
}

#[test]
fn rejects_arming() {
    use dope::runtime::process;
    let result = Join::scope(
        || {
            Filter::Timer
                .install()
                .expect("thread-local timer-settime filter");
            <Backend as Thread>::Timer::try_new(Positive::from_secs::<3600>()).map(drop)
        },
        process::STACK,
        |join| join.finish(),
    )
    .expect("watchdog rejection on the filtered thread");
    assert!(matches!(result, Err(Error::Arm(code)) if code.code().get() == libc::EPERM));
}

#[test]
fn pauses_on_refresh() {
    use dope::{
        core::{
            driver::{route::KeyTag, schedule::ready::Readiness},
            executor::{drive, session},
        },
        manifold::timing::watchdog,
        runtime::process,
    };
    use dope_test::{
        harness::Executor,
        setup::{profile, support::Targets as _},
    };
    use std::time::Duration;

    Join::scope(
        || {
            Executor((), profile::Datagram::timers::<1>())
                .try_clean::<()>(|core, (), _| {
                    let driver = core.driver_ref();
                    let start = driver.clock().now();
                    let period = Positive::from_secs::<1>();
                    let due = start.clamp_add(period);
                    let config = watchdog::Config::new(period, Positive::from_secs::<3600>())
                        .expect("watchdog period");
                    let owner = watchdog::Watchdog::<KeyTag<47>>::new(config, core.driver())
                        .expect("armed watchdog");
                    let ready = driver.ready();
                    let sibling = ready.make_slot(driver.target()).expect("sibling slot");
                    let source = (start.into(), Duration::from_secs(5));
                    let result = session::PROPAGATE.run(core, owner, source, |app| {
                        let turn = app.turn(due).expect("expire watchdog");
                        assert!(turn.finish().expect("commit expiration"));
                        assert!(ready.has_ready());
                        sibling.activate();
                        Filter::Timer.install().expect("deny refresh and disarm");
                        for _ in 0..2 {
                            assert!(matches!(
                                app.turn(due),
                                Err(drive::Error::TimerRefresh { cause, .. }) if cause.code().get() == libc::EPERM
                            ));
                        }
                        assert!(matches!(sibling.take(), Readiness::Ready));
                        assert!(!ready.has_ready());
                    });
                    assert!(matches!(
                        result,
                        Err(session::Error::Quiesce {
                            output: (),
                            drive: drive::Error::TimerRefresh { cause: refresh, .. },
                            disarm: Some(disarm),
                        }) if refresh.code().get() == libc::EPERM && disarm == refresh
                    ));
                    assert!(driver.timer().try_alarm().is_ok(), "released watchdog alarm");
                })
                .expect("retire filtered driver");
        },
        process::STACK,
        |join| join.finish(),
    )
    .expect("join filtered worker");
}
