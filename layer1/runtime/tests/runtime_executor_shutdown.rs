pub mod common;

use std::{cell::Cell, convert::Infallible, ops::ControlFlow, pin, task, time};

use dope_core::{
    dope_sys::thread,
    driver::schedule::ready::wake::Address,
    executor::{Requested, Startup as _, drain, drive, root::Runner as _, session::PROPAGATE},
};
use dope_runtime::{
    process::{self, control},
    shutdown,
};
use dope_test::{
    harness::{Executor, scenario::TIMEOUT},
    turn::Harness,
};
use o3::base::time::Positive;

use crate::common::{
    runtime::{
        executor::{client::Pending, shutdown::*},
        topology,
    },
    scenario::{
        app::Empty,
        rt::{QUIC, Shutdown},
    },
};

#[test]
fn installed_drain() {
    let config = Positive::from_millis::<50>();
    for deadline in [false, true] {
        let begun = Cell::new(false);
        let forced = Cell::new(false);
        let (source, trigger) = shutdown::Pair::new().expect("shutdown pair").split();
        Executor(source, topology::PROFILE_CONFIG)
            .try_clean(|session, _: &mut (), _| {
                let probe = DrainProbe {
                    begun: &begun,
                    forced: &forced,
                    remaining: Cell::new(3),
                    deadline: deadline.then(|| session.driver_ref().clock().now().into()),
                    shutdown: Cell::new(Some((trigger, config.get() * 2))),
                };
                PROPAGATE
                    .run(session, probe, (), |app| {
                        let result = app
                            .drive_drain((), config, Pending)
                            .expect("dependent drain");
                        assert!(matches!(result, ControlFlow::Continue(report)
                            if report.outcome() == drain::Outcome::Quiesced));
                    })
                    .expect("drain finalization");
            })
            .expect("drain worker");
        assert!(begun.get() && !forced.get());
    }
}

#[test]
fn run_stops_once() {
    let count = Count::default();
    let (source, trigger) = shutdown::Pair::new().expect("shutdown pair").split();
    Executor(source, QUIC)
        .try_clean(|session, _: &mut (), _| {
            trigger.fire().expect("fire runtime shutdown");
            PROPAGATE
                .run(session, &count, (), |app| {
                    let _: Requested<_> = app.run(()).expect("application drive");
                })
                .expect("application completion");
        })
        .expect("executor completion");
    count.assert_once();
}

#[test]
fn quiescent_precedes_park() {
    let calls = Cell::new(0);
    Executor::try_stopped(QUIC)
        .expect("shutdown")
        .try_clean(|session, _: &mut (), _| {
            PROPAGATE
                .run(session, Storm(&calls), TIMEOUT, |app| {
                    app.run(()).map(|_| ())
                })
                .expect("application teardown")
                .expect("application drive");
        })
        .expect("executor completion");
    assert_eq!(calls.get(), 0);
}

fn wait_for_shutdown(source: process::Shutdown<'_>) -> Result<(), Infallible> {
    Executor(source, QUIC)
        .try_clean(|session, _: &mut (), _| {
            PROPAGATE
                .run(session, Empty {}, TIMEOUT, |app| app.run(()).map(|_| ()))
                .expect("application teardown")
                .expect("application drive");
        })
        .expect("executor completion");
    Ok(())
}

#[test]
fn ready_install_shutdown() {
    let (main, worker) = control::Main::try_pair().expect("ready shutdown pair");
    let ((ready, stopped), outcome) = thread::Join::scope(
        move || worker.run(wait_for_shutdown),
        process::STACK,
        |join| (main.run(TIMEOUT, || ()), join.finish()),
    )
    .expect("runtime shutdown worker");

    assert!(ready.is_ok(), "runtime readiness");
    assert!(stopped.is_ok(), "runtime shutdown");
    assert!(matches!(outcome, control::Outcome::Done(())));
}

#[test]
fn ready_is_not_shutdown() {
    let (main, worker) = control::Main::try_pair().expect("worker lifecycle");
    Executor(&main, QUIC)
        .try_clean(|session, _: &mut (), _| {
            PROPAGATE
                .run(session, Empty {}, (), |app| {
                    let timeout = time::Duration::from_millis(1);
                    assert!(matches!(
                        app.run_turns(timeout, Pending),
                        Err(drive::Error::Timeout)
                    ));
                    let outcome = worker.run(|source| {
                        source.installed().expect("publish installation");
                        for consumed in [false, true] {
                            if consumed {
                                main.wait_ready(time::Duration::ZERO)
                                    .expect("installation record");
                            }
                            assert!(matches!(
                                app.run_turns(timeout, Pending),
                                Err(drive::Error::Timeout)
                            ));
                        }
                        source.terminal().fail().expect("publish terminal failure");
                        let _request = app
                            .run(TIMEOUT)
                            .expect("terminal shutdown before worker cleanup");
                        main.wait_done(time::Duration::ZERO)
                            .expect("retained failure record");
                        Ok::<_, Infallible>(())
                    });
                    assert!(matches!(
                        outcome,
                        control::Outcome::Failed { output: Ok(()), .. }
                    ));
                })
                .expect("observer cleanup");
        })
        .expect("observer completion");
}

#[test]
fn cancelled_ready() {
    let (main, worker) = control::Main::try_pair().expect("ready shutdown pair");
    assert!(matches!(
        main.wait_ready(time::Duration::ZERO),
        Err(control::WaitError::Timeout { .. })
    ));
    main.request().expect("pre-install shutdown");
    let outcome = worker.run(|source| {
        source
            .control()
            .wait_until(time::Instant::now())
            .expect("queued shutdown");
        wait_for_shutdown(source)
    });
    assert!(matches!(outcome, control::Outcome::Done(())));
    main.wait_ready(time::Duration::MAX)
        .expect("late installation");
    main.wait_done(time::Duration::ZERO)
        .expect("completed worker");
}

#[test]
fn drop_finishes_once() {
    let count = Count::default();
    Executor((), QUIC)
        .try_clean(|session, _: &mut (), _| {
            let clock = session.driver_ref().clock();
            let before = clock.now();
            let result = PROPAGATE
                .run(session, &count, (), |_| {
                    assert!(clock.now() >= before);
                    Err::<(), _>(19u8)
                })
                .expect("application cleanup");
            assert_eq!(result, Err(19));
        })
        .expect("executor completion");
    count.assert_once();
}

#[test]
fn shutdown_ignores_timers() {
    let count = Count::default();
    Executor((), QUIC)
        .try_clean(|session, _: &mut (), _| {
            let driver = session.driver_ref();
            let ready = Harness::try_root(driver).expect("ready slot");
            let clock = driver.clock();
            let now = clock.now();
            let limit = now.clamp_add(time::Duration::from_secs(60));
            let alarm = driver.timer().try_alarm().expect("timer alarm");
            alarm.arm(limit, Address::from(ready.target()));
            let alarm = pin::pin!(alarm);
            assert_eq!(
                alarm.as_ref().poll(now, Address::from(ready.target())),
                task::Poll::Pending
            );
            PROPAGATE
                .run(session, &count, TIMEOUT, |_| assert!(clock.now() >= now))
                .expect("application teardown must ignore unrelated timers");
            assert!(alarm.is_armed());
            alarm.clear();
        })
        .expect("executor completion");
    count.assert_once();
}
