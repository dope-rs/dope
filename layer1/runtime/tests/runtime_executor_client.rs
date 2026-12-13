use dope_core::executor::root::Runner;
use dope_core::executor::session;
use dope_core::executor::session::PROPAGATE;
use dope_test::harness::{Executor, scenario::TIMEOUT};
pub mod common;

use std::{cell::Cell, convert::Infallible, hint, mem, time::Duration};

use dope_core::driver::{
    route::Id,
    schedule::{self, clock},
    settings::errors::Claim,
};
use dope_core::executor::{InstallError, drive, drive::clock::Input};
use dope_runtime::process::{control, failure::bus};
use dope_test::alloc::Tracker;

use crate::common::{
    runtime::executor::{client::*, turns::Routes},
    scenario::rt::THROUGHPUT,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

fn no_alloc<'d>(app: &mut impl Runner<'d>, source: impl Input<'d> + Copy) {
    const ITERATIONS: usize = 4_096;
    let mut polls = Some(0);
    assert!(matches!(
        app.run_turns(source, Immediate(0, &mut polls)),
        Ok(0)
    ));
    Tracker::no_alloc(|| {
        for output in 0..ITERATIONS {
            let actual = app
                .run_turns(source, Immediate(output, &mut polls))
                .expect("immediate drive");
            assert_eq!(hint::black_box(actual), output);
        }
    });
    assert_eq!(polls, Some(ITERATIONS + 1));
}

#[test]
fn manual_clock_alloc() {
    let mut polls = Some(0);
    Executor((), THROUGHPUT)
        .try_clean(|session, _: &mut (), _| {
            let clock = session.driver_ref().clock();
            let start = clock
                .now()
                .try_add(Duration::from_millis(1))
                .expect("manual start deadline");
            PROPAGATE
                .run(session, App { value: 0 }, (start, TIMEOUT), |app| {
                    no_alloc(app, (start, TIMEOUT));
                    assert!(clock::Deadline::from(clock.now()) == start);
                    let later = (start.try_add(Duration::from_secs(7))).expect("later deadline");
                    let fixed = app
                        .run_turns((later, TIMEOUT), Immediate(13, &mut polls))
                        .expect("later logical turn");
                    assert!(clock::Deadline::from(clock.now()) == later);
                    assert_eq!(fixed, 13);

                    let Err(drive::Error::ClockMovedBackwards(error)) =
                        app.run_turns((start, TIMEOUT), Immediate(21, &mut polls))
                    else {
                        panic!("logical time regression")
                    };
                    assert_eq!(
                        error.current().checked_duration_since(error.requested()),
                        Some(Duration::from_secs(7))
                    );
                })
                .expect("manual session");
        })
        .expect("executor completion");
    assert_eq!(polls, Some(1));
}

#[test]
fn rejects_wall_regression() {
    Executor((), THROUGHPUT)
        .try_clean(|session, _: &mut (), _| {
            let future = session
                .driver_ref()
                .clock()
                .now()
                .try_add(Duration::from_secs(3600))
                .expect("manual future");
            assert!(
                PROPAGATE
                    .run(session, App { value: 0 }, (future, TIMEOUT), |_| {})
                    .is_ok()
            );

            let mut called = false;
            assert!(matches!(
                PROPAGATE.run(session, App { value: 0 }, (), |_| called = true),
                Err(session::Error::Drive(drive::Error::ClockMovedBackwards(_)))
            ));
            assert!(!called);
            assert!(
                PROPAGATE
                    .run(session, App { value: 0 }, (future, TIMEOUT), |_| {})
                    .is_ok()
            );
        })
        .expect("executor completion");
}

#[test]
fn reject_keeps_clock() {
    let (main, worker) = control::Main::try_pair().expect("installation lifecycle");
    let outcome = worker.run(|source| {
        Executor(source, THROUGHPUT)
            .try_clean(|session, _: &mut (), _| {
                let future = session
                    .driver_ref()
                    .clock()
                    .now()
                    .try_add(Duration::from_secs(3600))
                    .expect("manual future");
                let events = Cell::new(0);
                let mut called = false;
                assert!(matches!(
                    PROPAGATE.run(session,
                        Rejected::<true>(&events, Some(&main)),
                        (future, TIMEOUT),
                        |_| called = true,
                    ),
                    Err(session::Error::Install {
                        cause: InstallError::Coordinators { count, limit },
                        disarm: None,
                    })
                        if count.get() == schedule::LIMIT + 1 && limit == schedule::LIMIT
                ));
                assert_eq!(events.take(), 4);
                assert!(matches!(
                    PROPAGATE.run(session,
                        Routes {
                            primary: Rejected::<false>(&events, None),
                            app: Some(Duplicate),
                        },
                        (future, TIMEOUT),
                        |_| called = true,
                    ),
                    Err(session::Error::Install {
                        cause: InstallError::Claim(
                            Claim::DuplicateRoute(id)
                        ),
                        disarm: None,
                    }) if id == Id::fixed::<3>()
                ));
                assert_eq!(events.get(), 4);
                assert!(matches!(
                    PROPAGATE.run(session, App { value: 0 }, (), |_| called = true),
                    Err(session::Error::Drive(drive::Error::ClockMovedBackwards(error)))
                        if error.current() == future.into_raw()
                ));
                assert!(!called);
            })
            .expect("executor completion");
        Ok::<_, Infallible>(())
    });
    assert!(matches!(
        outcome,
        control::Outcome::Failed {
            output: Ok(()),
            report: bus::Report::Clean,
        }
    ));
}

#[test]
fn issued_is_owned() {
    let mut polls = Some(0);
    Executor((), THROUGHPUT)
        .try_clean(|session, _: &mut (), _| {
            PROPAGATE
                .run(session, App { value: 7 }, TIMEOUT, |app| {
                    let client = app.root_client();
                    assert!(matches!(app.run_turns((), Immediate(7, &mut polls)), Ok(7)));
                    assert!(matches!(
                        app.run_turns((), Immediate(11, &mut polls)),
                        Ok(11)
                    ));
                    assert_eq!(mem::size_of_val(&client.lease), 0);
                    assert_eq!(client.value, 7);
                    no_alloc(app, ());
                })
                .expect("client session");
        })
        .expect("executor completion");
    assert_eq!(polls, Some(2));
}

#[test]
fn issues_client() {
    let mut polls = Some(0);
    Executor((), THROUGHPUT)
        .try_clean(|session, _: &mut (), _| {
            PROPAGATE
                .run(
                    session,
                    Owner {
                        source: App { value: 29 },
                    },
                    TIMEOUT,
                    |app| {
                        assert!(matches!(app.run_turns((), Immediate(0, &mut polls)), Ok(0)));
                        Tracker::no_alloc(|| {
                            let client = app.root_client();
                            assert!(matches!(
                                app.run_turns((), Immediate(31, &mut polls)),
                                Ok(31)
                            ));
                            assert_eq!(client.value, 29);
                        });
                    },
                )
                .expect("nested client session");
        })
        .expect("executor completion");
    assert_eq!(polls, Some(2));
}
