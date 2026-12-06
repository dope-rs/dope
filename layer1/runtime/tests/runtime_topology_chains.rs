use std::{cell::Cell, convert::Infallible, pin, ptr};

use dope_core::{
    client,
    executor::{
        Build as _,
        drive::clock::Wall,
        session::{Completed, PROPAGATE, Session},
    },
    topology::lending,
};
use dope_runtime::shutdown;
use dope_test::reclaim::Events;

pub mod common;

use crate::common::runtime::topology::{PROFILE_CONFIG, stages};

#[test]
fn drains_after_client_drop() {
    for external in [false, true] {
        let events = Cell::new(0);
        let address = Cell::new(ptr::null());
        let mut reports = Events::default();
        let (source, trigger) = shutdown::Pair::new().expect("shutdown source").split();
        trigger.fire().expect("request shutdown");
        source.run(
            PROFILE_CONFIG,
            (),
            (),
            &mut reports,
            |_, _, session| {
                let _backing = stages::Backing(&events);
                let owner = stages::Owner {
                    events: &events,
                    address: &address,
                };
                if external {
                    let (result, ()) = PROPAGATE.lend(session, owner, |core, head| {
                        let client = head.root_client();
                        let state = pin::pin!(client);
                        let complete = match Session::admit(core, head, None) {
                            Ok(session) => session.with_app::<Wall, _, Infallible, _, _>(
                                stages::Borrowed(state.as_ref()),
                                Wall,
                                |app| (37_u8, app.run(())),
                            ),
                            Err(complete) => complete,
                        };
                        (complete, ())
                    });
                    let (value, request) = result
                        .as_ref()
                        .map_err(|error| match error {
                            lending::Error::Build(error) => match *error {},
                            lending::Error::Run(error) => error.cause(),
                        })
                        .expect("state ends before provider drain");
                    assert_eq!(*value, 37);
                    request.as_ref().expect("observed shutdown");
                } else {
                    let (result, ()) = PROPAGATE.lend(session, owner, |core, head| {
                        let client = head.root_client();
                        let complete = match Session::admit(core, head, None) {
                            Ok(session) => session.with_app::<Wall, _, Infallible, _, _>(
                                stages::App { client },
                                Wall,
                                |_| {
                                    assert_eq!(events.get(), 0x12);
                                    events.set(0x123);
                                },
                            ),
                            Err(complete) => complete,
                        };
                        (complete, ())
                    });
                    result.expect("child destruction precedes provider drain");
                }
            },
            |result| result.expect("lifecycle domain"),
        );
        assert_eq!(events.get(), 0x123456789a);
        assert!(
            reports.0.is_empty(),
            "unexpected native recovery: {:?}",
            reports.0
        );
    }
}

#[test]
fn lends_two_providers() {
    let events = [Cell::new(0), Cell::new(0)];
    let addrs = [Cell::new(ptr::null()), Cell::new(ptr::null())];
    let mut reports = Events::default();
    let (source, trigger) = shutdown::Pair::new().expect("shutdown source").split();
    trigger.fire().expect("request shutdown");
    source.run(
        PROFILE_CONFIG,
        (),
        (),
        &mut reports,
        |_, _, session| {
            let _first = stages::Backing(&events[0]);
            let _second = stages::Backing(&events[1]);
            let first = stages::Owner {
                events: &events[0],
                address: &addrs[0],
            };
            let second = stages::Owner {
                events: &events[1],
                address: &addrs[1],
            };
            let (result, ()) =
                PROPAGATE.lend(session, client::Pair::new(first, second), |core, head| {
                    let (first, second) = head.root_client();
                    let complete = match Session::admit(core, head, None) {
                        Ok(session) => session.with_app::<Wall, _, Infallible, _, _>(
                            stages::Clients { first, second },
                            Wall,
                            |_| {
                                for state in &events {
                                    assert_eq!(state.get(), 0x12);
                                    state.set(0x123);
                                }
                            },
                        ),
                        Err(complete) => complete,
                    };
                    (complete, ())
                });
            result.expect("both clients precede provider finalization");
        },
        |result| result.expect("paired provider domain"),
    );
    assert!(events.iter().all(|state| state.get() == 0x123456789a));
    assert_ne!(addrs[0].get(), addrs[1].get());
    assert!(reports.0.is_empty());
}

#[test]
fn rejects_held_provider() {
    for issued in [false, true] {
        let events = Cell::new(0);
        let address = Cell::new(ptr::null());
        let mut reports = Events::default();
        ().run(
            PROFILE_CONFIG,
            (),
            (),
            &mut reports,
            |_, _, session| {
                let _backing = stages::Backing(&events);
                let owner = stages::Owner {
                    events: &events,
                    address: &address,
                };
                if issued {
                    let (result, ()) = PROPAGATE.lend(session, owner, |core, head| {
                        let client = head.root_client();
                        let complete = Completed::<_, _, (), Wall>::reject(core, head, 37);
                        drop(client);
                        (complete, ())
                    });
                    assert!(matches!(result, Err(lending::Error::Build(37))));
                } else {
                    drop(owner);
                }
            },
            |result| result.expect("uninstalled domain"),
        );
        assert_eq!(events.get(), if issued { 0x159a } else { 0x9a });
        assert_eq!(address.get().is_null(), !issued);
        assert!(reports.0.is_empty());
    }
}
