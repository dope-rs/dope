use std::{cell::Cell, convert::Infallible, pin, ptr};

use dope_core::driver::life::{creation::Attempt, domain};
use dope_runtime::{
    client,
    executor::{self, Build as _, session::Completion},
    shutdown,
    topology::lending,
};
use dope_test::scope::Run;

pub mod common;

use crate::common::runtime::topology::{PROFILE_CONFIG, stages};

#[test]
fn drains_after_client_drop() {
    for external in [false, true] {
        let events = Cell::new(0);
        let address = Cell::new(ptr::null());
        let mut complete = Completion::new();
        let mut reports = Vec::new();
        let (source, trigger) = shutdown::Pair::new().expect("shutdown source").split();
        trigger.fire().expect("request shutdown");
        let mut attempt = Attempt::new();
        let generation = source
            .try_build(&mut attempt, PROFILE_CONFIG)
            .map_err(|error| format!("{:?}", error.kind()))
            .expect("lifecycle driver");
        let mut teardown = domain::Teardown::default();
        executor::enter(
            generation,
            &mut teardown,
            (),
            Run::new(|_, session| {
                let _backing = stages::Backing(&events);
                let owner = stages::Owner {
                    events: &events,
                    address: &address,
                };
                if external {
                    let (result, ()) =
                        session.with_provider(&mut complete, owner, |cold| {
                            let client = cold.root_client();
                            let state = pin::pin!(client);
                            let complete = match cold.admit(None) {
                                Ok(session) => session.with_app::<_, Infallible, _>(
                                    stages::Borrowed(state.as_ref()),
                                    |app| (37_u8, app.run()),
                                ),
                                Err(session) => session.complete(),
                            };
                            (complete, ())
                        });
                    let (value, request) = result.as_ref().map_err(|error| match error {
                        lending::Error::Build(error) => match *error {},
                        lending::Error::Run(error) => error.cause(),
                    }).expect("state ends before provider drain");
                    assert_eq!(*value, 37);
                    request.as_ref().expect("observed shutdown");
                } else {
                    let (result, ()) =
                        session.with_provider(&mut complete, owner, |cold| {
                            let client = cold.root_client();
                            let complete = match cold.admit(None) {
                                Ok(session) => session.with_app::<_, Infallible, _>(
                                    stages::App { client },
                                    |_| {
                                        assert_eq!(events.get(), 0x12);
                                        events.set(0x123);
                                    },
                                ),
                                Err(session) => session.complete(),
                            };
                            (complete, ())
                        });
                    result.expect("child destruction precedes provider drain");
                }
            }),
            |event| reports.push(event),
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("lifecycle domain");
        assert_eq!(events.get(), 0x123456789a);
        assert!(
            reports.is_empty(),
            "unexpected native recovery: {reports:?}"
        );
    }
}

#[test]
fn lends_two_providers() {
    let events = [Cell::new(0), Cell::new(0)];
    let addresses = [Cell::new(ptr::null()), Cell::new(ptr::null())];
    let mut complete = Completion::new();
    let mut reports = Vec::new();
    let (source, trigger) = shutdown::Pair::new().expect("shutdown source").split();
    trigger.fire().expect("request shutdown");
    let mut attempt = Attempt::new();
    let generation = source
        .try_build(&mut attempt, PROFILE_CONFIG)
        .map_err(|error| format!("{:?}", error.kind()))
        .expect("paired driver");
    let mut teardown = domain::Teardown::default();
    executor::enter(
        generation,
        &mut teardown,
        (),
        Run::new(|_, session| {
            let _first = stages::Backing(&events[0]);
            let _second = stages::Backing(&events[1]);
            let first = stages::Owner {
                events: &events[0],
                address: &addresses[0],
            };
            let second = stages::Owner {
                events: &events[1],
                address: &addresses[1],
            };
            let (result, ()) = session.with_provider(
                &mut complete,
                client::Pair::new(first, second),
                |cold| {
                    let (first, second) = cold.root_client();
                    let complete = match cold.admit(None) {
                        Ok(session) => session.with_app::<_, Infallible, _>(
                            stages::Clients { first, second },
                            |_| {
                                for state in &events {
                                    assert_eq!(state.get(), 0x12);
                                    state.set(0x123);
                                }
                            },
                        ),
                        Err(session) => session.complete(),
                    };
                    (complete, ())
                },
            );
            result.expect("both clients precede provider finalization");
        }),
        |event| reports.push(event),
    )
    .as_ref()
    .map_err(|error| error.cause())
    .expect("paired provider domain");
    assert!(events.iter().all(|state| state.get() == 0x123456789a));
    assert_ne!(addresses[0].get(), addresses[1].get());
    assert!(reports.is_empty());
}

#[test]
fn rejects_held_provider() {
    for issued in [false, true] {
        let events = Cell::new(0);
        let address = Cell::new(ptr::null());
        let mut complete = Completion::new();
        let mut reports = Vec::new();
        let mut attempt = Attempt::new();
        let generation =
            ().try_build(&mut attempt, PROFILE_CONFIG)
                .map_err(|error| format!("{:?}", error.kind()))
                .expect("uninstalled driver");
        let mut teardown = domain::Teardown::default();
        executor::enter(
            generation,
            &mut teardown,
            (),
            Run::new(|_, session| {
                let _backing = stages::Backing(&events);
                let owner = stages::Owner {
                    events: &events,
                    address: &address,
                };
                if issued {
                    let (result, ()) =
                        session.with_provider(&mut complete, owner, |session| {
                            let client = session.root_client();
                            let complete = session
                                .reject::<_, (), dope_runtime::executor::drive::clock::Wall>(37);
                            drop(client);
                            (complete, ())
                        });
                    assert!(matches!(result, Err(lending::Error::Build(37))));
                } else {
                    drop(owner);
                }
            }),
            |event| reports.push(event),
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("uninstalled domain");
        assert_eq!(events.get(), if issued { 0x159a } else { 0x9a });
        assert_eq!(address.get().is_null(), !issued);
        assert!(reports.is_empty());
    }
}
