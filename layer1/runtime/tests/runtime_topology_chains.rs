use std::{cell::Cell, convert::Infallible, pin, ptr};

use dope_core::{
    executor::{
        drive::clock::Wall,
        session::{Completed, Install, PROPAGATE},
    },
    io::socket::{self, install},
    topology::lending,
};
use dope_test::harness::Executor;

pub mod common;

use crate::common::{
    runtime::topology::{PROFILE_CONFIG, stages},
    scenario::rt::{QUIC, Shutdown},
};

#[test]
fn drains_after_client_drop() {
    for external in [false, true] {
        let events = Cell::new(0);
        let address = Cell::new(ptr::null());
        Executor::try_stopped(QUIC)
            .expect("shutdown")
            .try_clean(|session, _: &mut (), _| {
                let _backing = stages::Backing(&events);
                let observed = session.driver_ref();
                let [provider, socket] = [(); 2].map(|()| {
                    install::Install::bind_udp(
                        session.driver(),
                        ([127, 0, 0, 1], 0).into(),
                        socket::Config::<false>::for_datagram(None),
                    )
                    .expect("bind idle datagram")
                    .0
                });
                let owner = stages::Owner {
                    events: &events,
                    address: &address,
                    socket: Some(provider),
                };
                if external {
                    let (result, ()) = PROPAGATE.lend(session, owner, |core, head| {
                        let client = head.root_client();
                        let state = pin::pin!(client);
                        let complete = match Install::admit(core, head, ()) {
                            Ok(session) => session.with_app::<_, Infallible, _, _>(
                                stages::Borrowed(state.as_ref(), socket),
                                |app| (37_u8, app.run(())),
                            ),
                            Err(complete) => complete,
                        };
                        assert!(!observed.has_deferred());
                        (complete, ())
                    });
                    assert!(!observed.has_deferred());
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
                        let complete = match Install::admit(core, head, ()) {
                            Ok(session) => session.with_app::<_, Infallible, _, _>(
                                stages::App { client, socket },
                                |_| {
                                    assert_eq!(events.get(), 0x12);
                                    events.set(0x123);
                                },
                            ),
                            Err(complete) => complete,
                        };
                        assert!(!observed.has_deferred());
                        (complete, ())
                    });
                    assert!(!observed.has_deferred());
                    result.expect("child destruction precedes provider drain");
                }
            })
            .expect("lifecycle domain");
        assert_eq!(events.get(), 0x123456789a);
    }
}

#[test]
fn lends_two_providers() {
    let events = [Cell::new(0), Cell::new(0)];
    let addrs = [Cell::new(ptr::null()), Cell::new(ptr::null())];
    Executor::try_stopped(PROFILE_CONFIG)
        .expect("shutdown")
        .try_clean(|session, _: &mut (), _| {
            let [_first, _second] = events.each_ref().map(stages::Backing);
            let [first, second] = [0, 1].map(|i| stages::Owner {
                events: &events[i],
                address: &addrs[i],
                socket: None,
            });
            let (result, ()) =
                PROPAGATE.lend(session, lending::Pair::new(first, second), |core, head| {
                    let (first, second) = head.root_client();
                    let complete = match Install::admit(core, head, ()) {
                        Ok(session) => session.with_app::<_, Infallible, _, _>(
                            stages::Clients { first, second },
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
        })
        .expect("paired provider domain");
    assert!(events.iter().all(|state| state.get() == 0x123456789a));
    assert_ne!(addrs[0].get(), addrs[1].get());
}

#[test]
fn rejects_held_provider() {
    for issued in [false, true] {
        let events = Cell::new(0);
        let address = Cell::new(ptr::null());
        Executor((), PROFILE_CONFIG)
            .try_clean(|session, _: &mut (), _| {
                let _backing = stages::Backing(&events);
                let owner = stages::Owner {
                    events: &events,
                    address: &address,
                    socket: None,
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
            })
            .expect("uninstalled domain");
        assert_eq!(events.get(), if issued { 0x159a } else { 0x9a });
        assert_eq!(address.get().is_null(), !issued);
    }
}
