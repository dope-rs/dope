use dope_core::executor::Build as _;
use std::{cell::Cell, convert::Infallible, pin, ptr, time::Duration};

use dope_core::{
    Errno,
    driver::{route, schedule},
};
use dope_core::{
    executor::{
        InstallError,
        drive::{self, clock::Wall},
        session::{Error, PROPAGATE, Session},
    },
    topology::lending,
};
use dope_runtime::shutdown;
use dope_test::reclaim::Reports;

pub mod common;

use crate::common::runtime::{
    executor::disarm::{Child, Observer, Output},
    topology::PROFILE_CONFIG,
};

#[test]
fn install_retains_disarm() {
    let mut reports = Reports::new::<route::Route>(PROFILE_CONFIG, []);
    ().run(
        PROFILE_CONFIG,
        (),
        (),
        &mut reports,
        |_, _, session| {
            let events = Cell::new(0);
            let cause = Errno::try_from(libc::EPERM).expect("permission errno");
            let mut called = false;
            let app = Observer::<{ schedule::LIMIT + 1 }> {
                events: &events,
                stalled: false,
                cause,
            };
            let result = PROPAGATE.run(session, app, |_| called = true);
            assert!(
                matches!(&result, Err(Error::Install {
                            cause: InstallError::Coordinators { count, limit },
                            disarm: Some(error),
                        }) if count.get() == schedule::LIMIT + 1
                            && *limit == schedule::LIMIT && *error == cause),
                "{result:?}"
            );
            assert!(!called);
            assert_eq!(events.get(), 0x1234);
        },
        |result| result.expect("executor completion"),
    );
    reports.events().expect("valid reclaim observations");
}

#[test]
fn quiesce_disarm_output() {
    let mut reports = Reports::new::<route::Route>(PROFILE_CONFIG, []);
    ().run(
        PROFILE_CONFIG,
        (),
        (),
        &mut reports,
        |_, _, session| {
            let events = Cell::new(0);
            let out = Cell::new(false);
            let cause = Errno::try_from(libc::EPERM).expect("permission errno");
            let app = Observer::<0> {
                events: &events,
                stalled: true,
                cause,
            };
            {
                let error = PROPAGATE
                    .run_for(session, app, Duration::ZERO, |_| Err::<(), _>(Output(&out)))
                    .err()
                    .expect("retained output and cleanup failures");
                assert!(
                    matches!(&error, Error::Quiesce {
                                output: Err(output),
                                drive: drive::Error::QuiescenceTimeout,
                                disarm: Some(error),
                            } if *error == cause && ptr::eq(output.0, &out)),
                    "{:?}",
                    error.cause()
                );
                assert_eq!(events.get(), 0x1234);
                assert!(!out.get(), "callback output remains owned by its caller");
            }
            assert!(out.get());
        },
        |result| result.expect("executor completion"),
    );
    reports.events().expect("valid reclaim observations");
}

#[test]
fn lending_disarm_drop() {
    let mut reports = Reports::new::<route::Route>(PROFILE_CONFIG, []);
    let events = Cell::new(0);
    let cause = Errno::try_from(libc::EPERM).expect("permission errno");
    let (source, trigger) = shutdown::Pair::new().expect("shutdown source").split();
    trigger.fire().expect("request shutdown");
    source.run(
        PROFILE_CONFIG,
        (),
        (),
        &mut reports,
        |_, _, session| {
            let owner = Observer::<0> {
                events: &events,
                stalled: false,
                cause,
            };
            let (result, ()) = PROPAGATE.lend(session, owner, |core, head| {
                let client = head.root_client();
                let state = pin::pin!(client);
                let complete = match Session::admit(core, head, None) {
                    Ok(session) => session.with_app::<Wall, _, Infallible, _, _>(
                        Child {
                            client: state.as_ref(),
                        },
                        Wall,
                        |app| app.run(()),
                    ),
                    Err(complete) => complete,
                };
                (complete, ())
            });
            let error = match result.err().expect("reported cleanup failure") {
                lending::Error::Build(error) => match error {},
                lending::Error::Run(error) => error,
            };
            assert!(
                matches!(&error, Error::Quiesce {
                    output: Ok(_),
                    drive: drive::Error::TimerDisarm(error),
                    disarm: None,
                } if *error == cause),
                "{:?}",
                error.cause()
            );
            assert_eq!(events.get(), 0x162534, "client precedes provider cleanup");
        },
        |result| result.expect("lifecycle domain"),
    );
    reports.events().expect("valid reclaim observations");
}
