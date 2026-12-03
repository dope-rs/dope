use dope_core::executor::{Build as _, session::Session};
pub mod common;

use common::manifold::listener::reached;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use std::{cell::Cell, rc::Rc, time::Duration};

use common::{
    manifold::listener::{
        egress::{
            App, Event, RESPONSE,
            apps::{Bounded, BoundedEvent, Direct, DirectWrite},
        },
        pipeline::prefix::Admission,
    },
    scenario::case::{Failure, Listener},
};
use dope_core::driver::route::{self, FrameworkTag, KeyTag, Tag, kind};
use dope_manifold::network::wire::Identity;
use dope_manifold::{
    ConfigError,
    app::{creation, env::Bundle, receive},
    network::listener::{self, conn::write, handler},
    timing::Throughput,
};
use dope_net::{link::egress, tcp::Tcp};
use dope_runtime::random;
use dope_test::{
    alloc::Tracker,
    fibers,
    harness::{
        observe::Trace,
        peer,
        signals::{Gate, Progress as _},
    },
    reclaim::Reports,
};
use o3::buffer::storage;

fn observed(events: &[Event], expected: handler::Disposition) {
    assert!(matches!(events, [
        Event::Chunk(peer, input),
        Event::Admitted(Admission::Committed, (0, 0), before, after),
        Event::Released(conn, body, 0, cause),
        Event::Retired(retired, 1, 1),
    ] if input == b"request" && peer == conn && conn == retired && body == RESPONSE && *cause == expected && after + 1 == *before));
}

fn direct(event: DirectWrite) {
    assert!(matches!(
        event,
        DirectWrite {
            body: Some(_),
            allocations: (0, 0),
            result: Ok(())
        }
    ));
}

fn bounded(event: BoundedEvent) {
    assert!(match event {
        BoundedEvent::Resident(body) => body == Some(egress::ResidentSize::ZERO),
        BoundedEvent::Write {
            body,
            allocations,
            result,
        } => body.is_some() && allocations == (0, 0) && matches!(result, Ok(())),
        BoundedEvent::Deferred {
            body,
            called,
            result,
        } =>
            body.is_none()
                && !called
                && matches!(
                    result,
                    Err(write::error::Admission::Deferred(write::Deferred::Capacity))
                ),
        BoundedEvent::Activated { body, result } =>
            !matches!(body, Some(Some(_)))
                && matches!(result, Ok(()) | Err(write::error::Admission::Deferred(_))),
    });
}

#[test]
fn releases_on_send_abort() {
    for (direct, abort, expected) in [
        (0, false, handler::Disposition::Sent),
        (1, false, handler::Disposition::Sent),
        (0, true, handler::Disposition::Closed),
    ] {
        let closed = Gate::new();
        let released = Gate::new();
        let returned = Gate::new();
        let retired = Gate::new();
        let events = Rc::new(Trace::new());
        let queue = if abort {
            egress::Config::DEFAULT
        } else {
            let queue = egress::Config::shared(egress::Credit::new(
                egress::Entries::new(4),
                egress::Resident::new(64),
            ));
            assert!(
                queue
                    .chunks(dope_core::io::transfer::NonZero::fixed_size::<
                        { write::HEADER_CAPACITY },
                    >())
                    .is_none()
            );
            queue
        };
        let setup = Listener::new::<4>(Default::default())
            .direct(direct)
            .egress(queue);
        let (logic, wiring) = (
            App {
                response: RESPONSE,
                admitted: Gate::new(),
                closed: closed.clone(),
                released: released.clone(),
                returned: returned.clone(),
                retired: retired.clone(),
                abort,
                events: Rc::clone(&events),
            },
            Identity,
        );
        {
            let reports = setup
                .try_run::<Bundle<Tcp, Identity, Throughput>, _, _>(
                    logic,
                    wiring,
                    |case| {
                        peer::Peer::at(case.inspect().local_addr())
                            .exchange(b"request".to_vec(), |peer| {
                                reached(fibers::TEST.try_wait(case, &closed, 1), closed.hits(), 1);
                                reached(
                                    fibers::TEST.try_wait(case, &released, 1),
                                    released.hits(),
                                    1,
                                );
                                reached(
                                    fibers::TEST.try_wait(case, &returned, 1),
                                    returned.hits(),
                                    1,
                                );
                                reached(
                                    fibers::TEST.try_wait(case, &retired, 1),
                                    retired.hits(),
                                    1,
                                );
                                let response = peer
                                    .finish()
                                    .expect("finish client peer")
                                    .expect("client peer failed");
                                if abort {
                                    assert!(response.is_empty());
                                } else {
                                    assert_eq!(response, RESPONSE);
                                }
                                assert_eq!(
                                    released.hits(),
                                    1,
                                    "payload owner must retire exactly once"
                                );
                                assert_eq!(
                                    returned.hits(),
                                    1,
                                    "owner must cross one release callback"
                                );
                                assert_eq!(
                                    retired.hits(),
                                    1,
                                    "retirement audit must run exactly once"
                                );
                            })
                            .expect("spawn egress peer");
                    },
                    |native| {
                        native
                            .expect("native lifecycle")
                            .expect("application lifecycle")
                    },
                )
                .expect("listener layout");
            assert!(
                reports.events().expect("reclaimed events").is_empty(),
                "{reports:?}"
            );
        }
        observed(&events.values().expect("egress observations"), expected);
    }
}

#[test]
fn unbounded_uses_fallback() {
    let closed = Gate::new();
    let retired = Gate::new();
    let setup = Listener::new::<1>(Default::default()).minimal();
    let (logic, wiring) = (
        Direct {
            closed: closed.clone(),
            retired: retired.clone(),
            body: Cell::new(Some(
                storage::Shared::try_copy(&[0x5a; 2 * 1024 * 1024]).expect("body allocation"),
            )),
            observe: direct,
        },
        Identity,
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Identity, Throughput>, _, _>(
                logic,
                wiring,
                |case| {
                    peer::Peer::at(case.inspect().local_addr())
                        .exchange(b"request".to_vec(), |peer| {
                            reached(fibers::TEST.try_wait(case, &closed, 1), closed.hits(), 1);
                            reached(fibers::TEST.try_wait(case, &retired, 1), retired.hits(), 1);
                            let response = peer
                                .finish()
                                .expect("finish client peer")
                                .expect("client peer failed");
                            assert_eq!(response.len(), 1 + 2 * 1024 * 1024);
                            assert_eq!(response[0], 0xa5);
                            assert!(response[1..].iter().all(|byte| *byte == 0x5a));
                        })
                        .expect("spawn egress peer");
                },
                |native| {
                    native
                        .expect("native lifecycle")
                        .expect("application lifecycle")
                },
            )
            .expect("listener layout");
        assert!(
            reports.events().expect("reclaimed events").is_empty(),
            "{reports:?}"
        );
    }
}

#[test]
fn bounded_uses_queue() {
    let closed = Gate::new();
    let retired = Gate::new();
    let called = Rc::new(Cell::new(false));
    let setup = Listener::new::<2>(Default::default())
        .direct(0)
        .egress(egress::Config::shared(egress::Credit::fixed::<
            2,
            { 32 * 1024 },
        >()));
    let (logic, wiring) = (
        Bounded {
            closed: closed.clone(),
            retired: retired.clone(),
            called: called.clone(),
            observe: bounded,
        },
        Identity,
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Identity, Throughput>, _, _>(
                logic,
                wiring,
                |case| {
                    peer::Peer::at(case.inspect().local_addr())
                        .exchange(b"request".to_vec(), |peer| {
                            reached(fibers::TEST.try_wait(case, &closed, 1), closed.hits(), 1);
                            reached(fibers::TEST.try_wait(case, &retired, 1), retired.hits(), 1);
                            let response = peer
                                .finish()
                                .expect("finish client peer")
                                .expect("client peer failed");
                            assert_eq!(response[0], 0xb5);
                            assert_eq!(&response[1..response.len() - 1], RESPONSE);
                            assert_eq!(response.last(), Some(&0xc5));
                            assert!(
                                called.get(),
                                "the deferred builder must resume after credit release"
                            );
                        })
                        .expect("spawn egress peer");
                },
                |native| {
                    native
                        .expect("native lifecycle")
                        .expect("application lifecycle")
                },
            )
            .expect("listener layout");
        assert!(
            reports.events().expect("reclaimed events").is_empty(),
            "{reports:?}"
        );
    }
}

#[test]
fn bounded_needs_egress() {
    let setup = Listener::<receive::Borrowed>::new::<1>(Default::default())
        .direct(0)
        .egress(egress::Config::shared(egress::Credit::fixed::<
            1,
            { write::HEADER_CAPACITY as u32 - 1 },
        >()));
    let (logic, wiring) = (
        Bounded {
            closed: Gate::new(),
            retired: Gate::new(),
            called: Rc::new(Cell::new(false)),
            observe: bounded,
        },
        Identity,
    );
    let settings = setup
        .settings::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
        .expect("bounded listener resource claim");
    let entered = Cell::new(false);
    let (result, reports) = {
        let mut reports = Reports::new(settings, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        let outcome = ().run(
            settings,
            (),
            (),
            &mut reports,
            |(), _, session| {
                let install =
                    setup.into_install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>(wiring);
                let hash = random::HashState::new(
                    session.driver(),
                    listener::Domain::for_listener(<KeyTag<0> as route::App>::ID.raw()),
                );
                let watch = listener::Watch::new();
                let prepared = install
                    .prepare::<_, _, _>(hash, session.driver())
                    .map_err(Failure::Install)?;
                let native = prepared
                    .build(logic, &watch, session.driver())
                    .map_err(Failure::Install)?;
                Session::run_for(session, native, Duration::from_secs(2), |running| {
                    let _case = running;
                    entered.set(true)
                })
                .map_err(Failure::Application)
            },
            |native| native.expect("native lifecycle"),
        );
        (outcome, reports)
    };
    assert!(matches!(
        result,
        Err(Failure::Install(
            creation::Error::Config(ConfigError::ListenerBoundedEgress { body })
        )) if body == egress::ResidentSize::ZERO
    ));
    assert!(!entered.get());
    assert!(
        reports.events().expect("reclaimed events").is_empty(),
        "{reports:?}"
    );
}

#[test]
fn unbounded_needs_direct() {
    let setup = Listener::<receive::Borrowed>::new::<1>(Default::default())
        .direct(0)
        .egress(egress::Config::shared(egress::Credit::fixed::<
            1,
            { 2 * write::HEADER_CAPACITY as u32 },
        >()));
    let (logic, wiring) = (
        Direct {
            closed: Gate::new(),
            retired: Gate::new(),
            body: Cell::new(None),
            observe: direct,
        },
        Identity,
    );
    let settings = setup
        .settings::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
        .expect("unbounded listener resource claim");
    let entered = Cell::new(false);
    let (result, reports) = {
        let mut reports = Reports::new(settings, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        let outcome = ().run(
            settings,
            (),
            (),
            &mut reports,
            |(), _, session| {
                let install =
                    setup.into_install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>(wiring);
                let hash = random::HashState::new(
                    session.driver(),
                    listener::Domain::for_listener(<KeyTag<0> as route::App>::ID.raw()),
                );
                let watch = listener::Watch::new();
                let prepared = install
                    .prepare::<_, _, _>(hash, session.driver())
                    .map_err(Failure::Install)?;
                let native = prepared
                    .build(logic, &watch, session.driver())
                    .map_err(Failure::Install)?;
                Session::run_for(session, native, Duration::from_secs(2), |running| {
                    let _case = running;
                    entered.set(true)
                })
                .map_err(Failure::Application)
            },
            |native| native.expect("native lifecycle"),
        );
        (outcome, reports)
    };
    assert!(matches!(
        result,
        Err(Failure::Install(creation::Error::Config(
            ConfigError::ListenerUnboundedEgress
        )))
    ));
    assert!(!entered.get());
    assert!(
        reports.events().expect("reclaimed events").is_empty(),
        "{reports:?}"
    );
}
