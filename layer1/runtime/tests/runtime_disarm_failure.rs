use dope_runtime::executor::Build as _;
use std::{cell::Cell, convert::Infallible, pin, ptr, time::Duration};

use dope_core::{
    Errno,
    driver::{
        life::{creation::Attempt},
        schedule,
    },
};
use dope_runtime::{
    executor::{
        InstallError, drive,
        session::{Completion, Error},
    },
    shutdown,
    topology::lending,
};

pub mod common;

use crate::common::runtime::{
    executor::disarm::{Child, Observer, Output},
    topology::PROFILE_CONFIG,
};

#[test]
fn install_retains_disarm() {
    let mut finish = Completion::new();
    let mut create = Attempt::new();
    let executor = ().try_build(&mut create, PROFILE_CONFIG);
    executor
        .as_ref()
        .map_err(|error| error.kind())
        .expect("executor creation");
    {
        let generation = executor.ok().expect("validated executor");
        let mut teardown = dope_core::driver::life::domain::Teardown::default();
        dope_runtime::executor::enter(
            generation,
            &mut teardown,
            (),
            dope_test::scope::Run::new(|_, mut session| {
                let events = Cell::new(0);
                let cause = Errno::try_from(libc::EPERM).expect("permission errno");
                let mut called = false;
                let app = Observer::<{ schedule::LIMIT + 1 }> {
                    events: &events,
                    stalled: false,
                    cause,
                };
                let result = session.with_app(&mut finish, app, |_| called = true);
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
            }),
            |_| {},
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("executor completion");
    };
}

#[test]
fn quiesce_disarm_output() {
    let mut finish = Completion::new();
    let mut create = Attempt::new();
    let executor = ().try_build(&mut create, PROFILE_CONFIG);
    executor
        .as_ref()
        .map_err(|error| error.kind())
        .expect("executor creation");
    {
        let generation = executor.ok().expect("validated executor");
        let mut teardown = dope_core::driver::life::domain::Teardown::default();
        dope_runtime::executor::enter(
            generation,
            &mut teardown,
            (),
            dope_test::scope::Run::new(|_, mut session| {
                let events = Cell::new(0);
                let out = Cell::new(false);
                let cause = Errno::try_from(libc::EPERM).expect("permission errno");
                let app = Observer::<0> {
                    events: &events,
                    stalled: true,
                    cause,
                };
                {
                    let error = session
                        .with_quiesce(&mut finish, app, Duration::ZERO, |_| {
                            Err::<(), _>(Output(&out))
                        })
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
            }),
            |_| {},
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("executor completion");
    };
}

#[test]
fn lending_disarm_drop() {
    let events = Cell::new(0);
    let cause = Errno::try_from(libc::EPERM).expect("permission errno");
    let mut complete = Completion::new();
    let (source, trigger) = shutdown::Pair::new().expect("shutdown source").split();
    trigger.fire().expect("request shutdown");
    let mut attempt = Attempt::new();
    let generation = source
        .try_build(&mut attempt, PROFILE_CONFIG)
        .map_err(|error| format!("{:?}", error.kind()))
        .expect("observer driver");
    let mut teardown = dope_core::driver::life::domain::Teardown::default();
    dope_runtime::executor::enter(
        generation,
        &mut teardown,
        (),
        dope_test::scope::Run::new(|_, session| {
            let owner = Observer::<0> {
                events: &events,
                stalled: false,
                cause,
            };
            let (result, ()) = session.with_provider(&mut complete, owner, |cold| {
                let client = cold.root_client();
                let state = pin::pin!(client);
                let complete = match cold.admit(None) {
                    Ok(session) => session.with_app::<_, Infallible, _>(
                        Child {
                            client: state.as_ref(),
                        },
                        |app| app.run(),
                    ),
                    Err(session) => session.complete(),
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
        }),
        |_| {},
    )
    .as_ref()
    .map_err(|error| error.cause())
    .expect("lifecycle domain");
}
