use dope_core::executor::session;
use dope_core::executor::{Build as _, session::PROPAGATE};
use dope_test::{harness::scenario::TIMEOUT, reclaim::Events};
pub mod common;

use std::{cell::RefCell, convert::Infallible, hint, mem, time::Duration};

use dope_core::driver::{
    route::Id,
    schedule::{self, clock},
    settings::errors::Claim,
};
use dope_core::executor::{InstallError, drive};
use dope_runtime::process::{control, failure::bus};
use dope_test::alloc::Tracker;

use crate::common::{runtime::executor::client::*, scenario::rt::THROUGHPUT};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn manual_clock_alloc() {
    let mut polls = Some(0);
    let mut reports = Events::default();

    ().run(
        THROUGHPUT,
        (),
        (),
        &mut reports,
        |_, _, session| {
            let clock = session.driver_ref().clock();
            let start = clock
                .now()
                .try_add(Duration::from_millis(1))
                .expect("manual start deadline");
            assert!(
                PROPAGATE
                    .run_at(session, App { value: 0 }, start, TIMEOUT, |app| {
                        let warm = app
                            .drive_on((start, TIMEOUT), Immediate(0, &mut polls))
                            .expect("warm manual drive");
                        assert!(clock::Deadline::from(clock.now()) == start);
                        assert_eq!(warm, 0);
                        let usage = Tracker::during(|| {
                            for output in 0..ITERATIONS {
                                let fixed = app
                                    .drive_on((start, TIMEOUT), Immediate(output, &mut polls))
                                    .expect("manual drive");
                                assert_eq!(hint::black_box(fixed), output);
                            }
                        });
                        assert_eq!(usage, (0, 0));
                        let later =
                            (start.try_add(Duration::from_secs(7))).expect("later deadline");
                        let fixed = app
                            .drive_on((later, TIMEOUT), Immediate(13, &mut polls))
                            .expect("later logical turn");
                        assert!(clock::Deadline::from(clock.now()) == later);
                        assert_eq!(fixed, 13);

                        let error = match app.drive_on((start, TIMEOUT), Immediate(21, &mut polls))
                        {
                            Err(drive::Error::ClockMovedBackwards(error)) => Some(error),
                            _ => None,
                        }
                        .expect("logical time regression must retain its exact failure");
                        assert_eq!(
                            error.current().checked_duration_since(error.requested()),
                            Some(Duration::from_secs(7))
                        );
                    })
                    .is_ok()
            );
        },
        |result| result.expect("executor completion"),
    );
    reports.assert_empty();
    assert_eq!(polls, Some(ITERATIONS + 2));
}

#[test]
fn rejects_wall_regression() {
    let mut reports = Events::default();

    ().run(
        THROUGHPUT,
        (),
        (),
        &mut reports,
        |_, _, session| {
            let future = session
                .driver()
                .driver_ref()
                .clock()
                .now()
                .try_add(Duration::from_secs(3600))
                .expect("manual future");
            assert!(
                PROPAGATE
                    .run_at(session, App { value: 0 }, future, TIMEOUT, |_| {})
                    .is_ok()
            );

            let mut called = false;
            assert!(matches!(
                PROPAGATE.run(session, App { value: 0 }, |_| called = true),
                Err(session::Error::Drive(drive::Error::ClockMovedBackwards(_)))
            ));
            assert!(!called);
            assert!(
                PROPAGATE
                    .run_at(session, App { value: 0 }, future, TIMEOUT, |_| {})
                    .is_ok()
            );
        },
        |result| result.expect("executor completion"),
    );
    reports.assert_empty();
}

#[test]
fn reject_keeps_clock() {
    let mut reports = Events::default();

    let (main, worker) = control::Main::try_pair().expect("installation lifecycle");
    let outcome = worker.run(|source| {
        source.run(
            THROUGHPUT,
            (),
            (),
            &mut reports,
            |_, _, session| {
                let future = session
                    .driver()
                    .driver_ref()
                    .clock()
                    .now()
                    .try_add(Duration::from_secs(3600))
                    .expect("manual future");
                let events = RefCell::new(Vec::new());
                let mut called = false;
                assert!(matches!(
                    PROPAGATE.run_at(session,
                        Rejected::<true>(&events, Some(&main)),
                        future,
                        TIMEOUT,
                        |_| called = true,
                    ),
                    Err(session::Error::Install {
                        cause: InstallError::Coordinators { count, limit },
                        disarm: None,
                    })
                        if count.get() == schedule::LIMIT + 1 && limit == schedule::LIMIT
                ));
                assert!(
                    matches!(
                        events.borrow().as_slice(),
                        [
                            Lifecycle::Installed,
                            Lifecycle::Stopped(Some(Ok(()))),
                            Lifecycle::Finished,
                            Lifecycle::Dropped,
                        ]
                    ),
                    "failure precedes cleanup: {:?}",
                    events.borrow()
                );
                events.borrow_mut().clear();
                assert!(matches!(
                    PROPAGATE.run_at(session,
                        Rejected::<false>(&events, None),
                        future,
                        TIMEOUT,
                        |_| called = true,
                    ),
                    Err(session::Error::Install {
                        cause: InstallError::Claim(
                            Claim::DuplicateRoute(id)
                        ),
                        disarm: None,
                    }) if id == Id::fixed::<3>()
                ));
                assert!(
                    matches!(
                        events.borrow().as_slice(),
                        [
                            Lifecycle::Installed,
                            Lifecycle::Stopped(None),
                            Lifecycle::Finished,
                            Lifecycle::Dropped,
                        ]
                    ),
                    "claim rejection lifecycle: {:?}",
                    events.borrow()
                );
                assert!(matches!(
                    PROPAGATE.run(session, App { value: 0 }, |_| called = true),
                    Err(session::Error::Drive(drive::Error::ClockMovedBackwards(error)))
                        if error.current() == future.into_raw()
                ));
                assert!(!called);
            },
            |result| result.expect("executor completion"),
        );
        Ok::<_, Infallible>(())
    });
    assert!(matches!(
        outcome,
        control::Outcome::Failed {
            output: Ok(()),
            report: bus::Report::Clean,
        }
    ));
    reports.assert_empty();
}

#[test]
fn issued_is_owned() {
    let mut polls = Some(0);
    let mut reports = Events::default();

    ().run(
        THROUGHPUT,
        (),
        (),
        &mut reports,
        |_, _, session| {
            assert!(
                PROPAGATE
                    .run_for(session, App { value: 7 }, TIMEOUT, |app| {
                        let client = app.root_client();
                        assert!(matches!(app.drive(Immediate(7, &mut polls)), Ok(7)));
                        assert!(matches!(app.drive(Immediate(11, &mut polls)), Ok(11)));
                        let (lease, value) = client.parts();
                        assert_eq!(mem::size_of_val(lease), 0);
                        assert_eq!(value, 7);
                    })
                    .is_ok()
            );
        },
        |result| result.expect("executor completion"),
    );
    reports.assert_empty();
    assert_eq!(polls, Some(2));
}

#[test]
fn issues_client() {
    let mut polls = Some(0);
    let mut reports = Events::default();

    ().run(
        THROUGHPUT,
        (),
        (),
        &mut reports,
        |_, _, session| {
            assert!(
                PROPAGATE
                    .run_for(
                        session,
                        Owner {
                            source: App { value: 29 }
                        },
                        TIMEOUT,
                        |app| {
                            assert!(matches!(app.drive(Immediate(0, &mut polls)), Ok(0)));
                            let usage = Tracker::during(|| {
                                let client = app.root_client();
                                assert!(matches!(app.drive(Immediate(31, &mut polls)), Ok(31)));
                                assert_eq!(client.parts().1, 29);
                            });
                            assert_eq!(usage, (0, 0));
                        }
                    )
                    .is_ok()
            );
        },
        |result| result.expect("executor completion"),
    );
    reports.assert_empty();
    assert_eq!(polls, Some(2));
}

#[test]
fn immediate_no_alloc() {
    let mut polls = Some(0);
    let mut reports = Events::default();

    ().run(
        THROUGHPUT,
        (),
        (),
        &mut reports,
        |_, _, session| {
            assert!(
                PROPAGATE
                    .run_for(session, App { value: 0 }, TIMEOUT, |app| {
                        assert!(matches!(app.drive(Immediate(0, &mut polls)), Ok(0)));
                        let usage = Tracker::during(|| {
                            for output in 0..ITERATIONS {
                                let actual = app
                                    .drive(Immediate(output, &mut polls))
                                    .expect("immediate drive");
                                assert_eq!(hint::black_box(actual), output);
                            }
                        });
                        assert_eq!(usage, (0, 0));
                    })
                    .is_ok()
            );
        },
        |result| result.expect("executor completion"),
    );
    reports.assert_empty();
    assert_eq!(polls, Some(ITERATIONS + 1));
}
