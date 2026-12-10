use dope_core::{
    executor::{Build as _, Requested, session::PROPAGATE},
    platform::thread,
};
use dope_test::{harness::scenario::TIMEOUT, reclaim::Events};
use o3::base::{num::Epoch, time::Positive};
pub mod common;

use std::{cell::Cell, convert::Infallible, ops::ControlFlow, pin, rc::Rc, task, time};

use dope_core::driver::{route, route::indices::SlotIndex, schedule::ready::wake::Waker};
use dope_core::executor::drain;
use dope_runtime::{
    process::{self, control},
    shutdown,
};

use crate::common::{
    runtime::{
        executor::{client::Pending, shutdown::*},
        topology,
    },
    scenario::{app::Empty, rt::QUIC},
};

#[test]
fn installed_drain() {
    drain(
        Positive::from_millis::<50>(),
        3,
        drain::Outcome::Quiesced,
        false,
    );
}

#[test]
fn drain_deadline_resumes() {
    drain(
        Positive::from_millis::<50>(),
        3,
        drain::Outcome::Quiesced,
        true,
    );
}

#[test]
fn deadline_forces_drain() {
    let config = Positive::from_millis::<1>();
    drain(config, usize::MAX, drain::Outcome::Forced, false);
}

#[test]
fn run_stops_once() {
    let stops = Rc::new(Cell::new(Some(0)));
    let ends = Rc::new(Cell::new(Some(0)));
    let pair = (shutdown::Pair::new()).expect("shutdown pair");
    let (source, trig) = pair.split();
    let mut reports = Events::default();

    source.run(
        QUIC,
        (),
        (),
        &mut reports,
        |_, _, sess| {
            assert!(trig.fire().is_ok(), "fire runtime shutdown");
            let request = PROPAGATE.run(
                sess,
                Count {
                    stops: Rc::clone(&stops),
                    ends: Rc::clone(&ends),
                    root: None,
                },
                (),
                |app| app.run(()),
            );
            request
                .as_ref()
                .map_err(|error| error.cause())
                .expect("application completion");
            let _request: Requested<_> = request
                .ok()
                .expect("validated application")
                .expect("application drive");
        },
        |result| result.expect("executor completion"),
    );
    reports.assert_empty();

    assert_eq!(stops.get(), Some(1));
    assert_eq!(ends.get(), Some(1));
}

#[test]
fn quiescent_precedes_park() {
    let calls = Rc::new(Cell::new(Some(0)));
    let pair = (shutdown::Pair::new()).expect("shutdown pair");
    let (source, trig) = pair.split();
    assert!(trig.fire().is_ok(), "pre-install shutdown");
    let mut reports = Events::default();

    source.run(
        QUIC,
        (),
        (),
        &mut reports,
        |_, _, sess| {
            PROPAGATE
                .run(
                    sess,
                    Storm {
                        calls: Rc::clone(&calls),
                    },
                    TIMEOUT,
                    |app| app.run(()).map(|_| ()),
                )
                .expect("application teardown")
                .expect("application drive");
        },
        |result| result.expect("executor completion"),
    );
    reports.assert_empty();

    assert_eq!(calls.get(), Some(0));
}

#[test]
fn ready_install_shutdown() {
    let (main, worker) = control::Main::try_pair().expect("ready shutdown pair");
    let ((ready, stopped), outcome) = thread::Join::scope(
        move || {
            worker.run(|source| {
                let mut reports = Events::default();

                source.run(
                    QUIC,
                    (),
                    (),
                    &mut reports,
                    |_, _, sess| {
                        PROPAGATE
                            .run(sess, Empty {}, TIMEOUT, |app| app.run(()).map(|_| ()))
                            .expect("application teardown")
                            .expect("application drive");
                    },
                    |result| result.expect("executor completion"),
                );
                reports.assert_empty();
                Ok::<_, Infallible>(())
            })
        },
        process::STACK,
        |join| {
            let result = main.run(TIMEOUT, || ());
            (result, join.finish())
        },
    )
    .expect("runtime shutdown worker");

    assert!(ready.is_ok(), "runtime readiness");
    assert!(stopped.is_ok(), "runtime shutdown");
    assert!(matches!(outcome, control::Outcome::Done(())));
}

#[test]
fn ready_is_not_shutdown() {
    use crate::common::runtime::executor::client::Pending;
    use dope_core::executor::{Startup as _, drive};

    let (main, worker) = control::Main::try_pair().expect("worker lifecycle");
    let mut reports = Events::default();
    (&main).run(
        QUIC,
        (),
        (),
        &mut reports,
        |_, _, session| {
            PROPAGATE
                .run(session, Empty {}, (), |app| {
                    assert!(matches!(
                        app.drive(time::Duration::from_millis(1), Pending),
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
                                app.drive(time::Duration::from_millis(1), Pending),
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
        },
        |result| result.expect("observer completion"),
    );
    reports.assert_empty();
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
        let mut reports = Events::default();

        source.run(
            QUIC,
            (),
            (),
            &mut reports,
            |_, _, sess| {
                PROPAGATE
                    .run(sess, Empty {}, TIMEOUT, |app| app.run(()).map(|_| ()))
                    .expect("application teardown")
                    .expect("application drive");
            },
            |result| result.expect("executor completion"),
        );
        reports.assert_empty();
        Ok::<_, Infallible>(())
    });
    assert!(matches!(outcome, control::Outcome::Done(())));
    main.wait_ready(time::Duration::MAX)
        .expect("late installation");
    main.wait_done(time::Duration::ZERO)
        .expect("completed worker");
}

#[test]
fn drop_finishes_once() {
    let stops = Rc::new(Cell::new(Some(0)));
    let ends = Rc::new(Cell::new(Some(0)));
    let mut reports = Events::default();

    ().run(
        QUIC,
        (),
        (),
        &mut reports,
        |_, _, sess| {
            let clock = sess.driver().driver_ref().clock();
            let before = clock.now();
            let result = PROPAGATE
                .run(
                    sess,
                    Count {
                        stops: Rc::clone(&stops),
                        ends: Rc::clone(&ends),
                        root: None,
                    },
                    (),
                    |_| {
                        assert!(clock.now() >= before);
                        Err::<(), _>(19u8)
                    },
                )
                .expect("application cleanup");
            assert_eq!(result, Err(19));
        },
        |result| result.expect("executor completion"),
    );
    reports.assert_empty();

    assert_eq!(stops.get(), Some(1));
    assert_eq!(ends.get(), Some(1));
}

#[test]
fn shutdown_ignores_timers() {
    let stops = Rc::new(Cell::new(Some(0)));
    let ends = Rc::new(Cell::new(Some(0)));
    let mut reports = Events::default();

    ().run(
        QUIC,
        (),
        (),
        &mut reports,
        |_, _, sess| {
            let driver = sess.driver().driver_ref();
            let target = driver
                .targets::<route::KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .dispatch();
            let ready = (driver.ready().make_slot(target)).expect("ready slot");
            let access = sess.driver();
            let clock = driver.clock();
            let now = clock.now();
            let limit = now.clamp_add(time::Duration::from_secs(60));
            let timer = access.driver_ref().timer();
            let alarm = (timer.try_alarm()).expect("timer alarm");
            alarm.arm(limit, Waker::from(ready.target()));
            let alarm = pin::pin!(alarm);
            assert_eq!(
                alarm.as_ref().poll(now, Waker::from(ready.target()),),
                task::Poll::Pending,
            );

            assert!(
                PROPAGATE
                    .run(
                        sess,
                        Count {
                            stops: Rc::clone(&stops),
                            ends: Rc::clone(&ends),
                            root: None
                        },
                        TIMEOUT,
                        |_| assert!(clock.now() >= now)
                    )
                    .is_ok(),
                "application teardown must ignore unrelated timers"
            );

            assert!(alarm.is_armed());
            alarm.clear();
        },
        |result| result.expect("executor completion"),
    );
    reports.assert_empty();

    assert_eq!(stops.get(), Some(1));
    assert_eq!(ends.get(), Some(1));
}

fn drain(config: Positive, count: usize, outcome: drain::Outcome, deadline: bool) {
    let begun = Rc::new(Cell::new(false));
    let forced = Rc::new(Cell::new(false));
    let pair = (shutdown::Pair::new()).expect("shutdown pair");
    let (source, trig) = pair.split();
    let shutdown = if outcome == drain::Outcome::Quiesced {
        Some((trig, config.get() * 2))
    } else {
        assert!(trig.fire().is_ok());
        None
    };
    let mut reports = Events::default();

    source.run(
        topology::PROFILE_CONFIG,
        (),
        (),
        &mut reports,
        |_, _, session| {
            let probe = DrainProbe {
                begun: Rc::clone(&begun),
                forced: Rc::clone(&forced),
                remaining: count,
                deadline: deadline.then(|| session.driver().driver_ref().clock().now().into()),
                shutdown,
            };
            PROPAGATE
                .run(session, probe, (), |app| {
                    let ControlFlow::Continue(report) = app
                        .drive_drain((), config, Pending)
                        .expect("dependent drain")
                    else {
                        panic!("pending root completed");
                    };
                    assert!(report.outcome() == outcome, "unexpected drain outcome");
                })
                .expect("drain finalization");
        },
        |result| result.expect("drain worker"),
    );
    reports.assert_empty();

    assert!(begun.get());
    assert_eq!(forced.get(), outcome == drain::Outcome::Forced);
}
