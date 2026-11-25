pub mod common;

use common::manifold::listener::reached;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use std::{cell::Cell, rc::Rc};

use common::{
    manifold::listener::{
        egress::{
            App, Event, RESPONSE,
            apps::{Bounded, BoundedEvent, Direct, DirectWrite},
        },
        pipeline::prefix::Admission,
    },
    scenario::case::{Failure, listener::Listener},
};
use dope_core::driver::route::KeyTag;
use dope_manifold::{
    ConfigError,
    app::{creation, env::Bundle},
    network::listener::{conn::write, handler},
    timing::Throughput,
};
use dope_manifold::network::connection::egress;
use dope_net::tcp::Tcp;
use dope_manifold::network::wire::Identity;
use dope_runtime::executor::session::Completion;
use dope_test::{
    alloc::Tracker,
    harness::{
        observe::Trace,
        peer,
        signals::{Gate, Progress as _},
    },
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
        BoundedEvent::Resident(body) => body == Some(dope_net::link::egress::ResidentSize::ZERO),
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
fn owned_releases_after_send_or_abort() {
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
            dope_net::link::egress::Config::DEFAULT
        } else {
            let queue = dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::new(
                dope_net::link::egress::Entries::new(4),
                dope_net::link::egress::Resident::new(64),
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
        let scenario_listener = Listener::new::<4>(Default::default())
            .direct(direct)
            .egress(queue);
        let (scenario_application, scenario_wire) = (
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
        let scenario_runtime = scenario_listener
            .runtime::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
            .expect("listener layout");
        scenario_runtime.run(
    <dope_core::driver::route::FrameworkTag<dope_core::driver::route::kind::Any> as dope_core::driver::route::Tag>::ROUTE,
    dope_test::scope::Run::new(|_, session| {
        scenario_listener.run::<KeyTag<0>, _, Bundle<Tcp, Identity, Throughput>, _, _>(
            session, scenario_application, scenario_wire,
            |case| {
            peer::Peer::at(case.addr())
                .exchange(b"request".to_vec(), |peer| {
                    reached(case.try_wait(&closed, 1), closed.hits(), 1);
                    reached(case.try_wait(&released, 1), released.hits(), 1);
                    reached(case.try_wait(&returned, 1), returned.hits(), 1);
                    reached(case.try_wait(&retired, 1), retired.hits(), 1);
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
                    assert_eq!(returned.hits(), 1, "owner must cross one release callback");
                    assert_eq!(retired.hits(), 1, "retirement audit must run exactly once");
                })
                .expect("spawn egress peer");
        },
        )
    }),
);
        observed(&events.values().expect("egress observations"), expected);
    }
}

#[test]
fn unbounded_uses_fallback() {
    let closed = Gate::new();
    let retired = Gate::new();
    let scenario_listener = Listener::new::<1>(Default::default()).minimal();
    let (scenario_application, scenario_wire) = (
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
    let scenario_runtime = scenario_listener
        .runtime::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
        .expect("listener layout");
    scenario_runtime.run(
    <dope_core::driver::route::FrameworkTag<dope_core::driver::route::kind::Any> as dope_core::driver::route::Tag>::ROUTE,
    dope_test::scope::Run::new(|_, session| {
        scenario_listener.run::<KeyTag<0>, _, Bundle<Tcp, Identity, Throughput>, _, _>(
            session, scenario_application, scenario_wire,
            |case| {
        peer::Peer::at(case.addr())
            .exchange(b"request".to_vec(), |peer| {
                reached(case.try_wait(&closed, 1), closed.hits(), 1);
                reached(case.try_wait(&retired, 1), retired.hits(), 1);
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
        )
    }),
);
}

#[test]
fn bounded_uses_queue() {
    let closed = Gate::new();
    let retired = Gate::new();
    let called = Rc::new(Cell::new(false));
    let scenario_listener =
        Listener::new::<2>(Default::default())
            .direct(0)
            .egress(dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::fixed::<
                2,
                { 32 * 1024 },
            >()));
    let (scenario_application, scenario_wire) = (
        Bounded {
            closed: closed.clone(),
            retired: retired.clone(),
            called: called.clone(),
            observe: bounded,
        },
        Identity,
    );
    let scenario_runtime = scenario_listener
        .runtime::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
        .expect("listener layout");
    scenario_runtime.run(
    <dope_core::driver::route::FrameworkTag<dope_core::driver::route::kind::Any> as dope_core::driver::route::Tag>::ROUTE,
    dope_test::scope::Run::new(|_, session| {
        scenario_listener.run::<KeyTag<0>, _, Bundle<Tcp, Identity, Throughput>, _, _>(
            session, scenario_application, scenario_wire,
            |case| {
        peer::Peer::at(case.addr())
            .exchange(b"request".to_vec(), |peer| {
                reached(case.try_wait(&closed, 1), closed.hits(), 1);
                reached(case.try_wait(&retired, 1), retired.hits(), 1);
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
        )
    }),
);
}

#[test]
fn bounded_needs_egress() {
    let mut finish = Completion::new();
    let scenario_listener =
        Listener::new::<1>(Default::default())
            .direct(0)
            .egress(dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::fixed::<
                1,
                { write::HEADER_CAPACITY as u32 - 1 },
            >()));
    let (scenario_application, scenario_wire) = (
        Bounded {
            closed: Gate::new(),
            retired: Gate::new(),
            called: Rc::new(Cell::new(false)),
            observe: bounded,
        },
        Identity,
    );
    let scenario_runtime = scenario_listener
        .runtime::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
        .expect("bounded listener resource claim");
    let entered = Cell::new(false);
    let (result, reports) = {
        let mut scenario_reports = dope_test::reclaim::Reports::new(
    scenario_runtime.config(), [<dope_core::driver::route::FrameworkTag<dope_core::driver::route::kind::Any> as dope_core::driver::route::Tag>::ROUTE],
);
        let scenario_result = dope_test::scope::Driver::new(scenario_runtime.config()).run(
            (),
            dope_test::scope::Run::new(|_, mut session| {
                let scenario_install = scenario_listener
                    .into_install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>(scenario_wire);
                let scenario_hash = dope_runtime::random::HashState::new(
                    &session.driver(),
                    dope_manifold::network::listener::Domain::for_listener(
                        <KeyTag<0> as dope_core::driver::route::Identity>::ID.raw(),
                    ),
                );
                let scenario_watch = dope_manifold::network::listener::Watch::new();
                let scenario_prepared = scenario_install
                    .prepare::<_, _, _>(scenario_hash, &mut session.driver())
                    .map_err(crate::common::scenario::case::Failure::Install)?;
                let scenario_native = scenario_prepared
                    .build(scenario_application, &scenario_watch, &mut session.driver())
                    .map_err(crate::common::scenario::case::Failure::Install)?;
                session
                    .with_quiesce(
                        &mut finish,
                        dope_manifold::app::Host::new(scenario_native),
                        std::time::Duration::from_secs(2),
                        |mut scenario_app| {
                            let addr = scenario_app
                                .inspect(|host| host.manifold(), |server| server.local_addr());
                            let mut _case =
                                crate::common::scenario::TcpCase::new(scenario_app, addr);
                            entered.set(true)
                        },
                    )
                    .map_err(crate::common::scenario::case::Failure::Application)
            }),
            |event| scenario_reports.push(event),
            crate::common::scenario::case::checked,
        );
        (scenario_result, scenario_reports)
    };
    assert!(matches!(
        result,
        Err(Failure::Install(
            creation::Error::Config(ConfigError::ListenerBoundedEgress { body })
        )) if body == dope_net::link::egress::ResidentSize::ZERO
    ));
    assert!(!entered.get());
    assert!(
        reports.events().expect("reclaimed events").is_empty(),
        "{reports:?}"
    );
}

#[test]
fn unbounded_needs_direct() {
    let mut finish = Completion::new();
    let scenario_listener =
        Listener::new::<1>(Default::default())
            .direct(0)
            .egress(dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::fixed::<
                1,
                { 2 * write::HEADER_CAPACITY as u32 },
            >()));
    let (scenario_application, scenario_wire) = (
        Direct {
            closed: Gate::new(),
            retired: Gate::new(),
            body: Cell::new(None),
            observe: direct,
        },
        Identity,
    );
    let scenario_runtime = scenario_listener
        .runtime::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
        .expect("unbounded listener resource claim");
    let entered = Cell::new(false);
    let (result, reports) = {
        let mut scenario_reports = dope_test::reclaim::Reports::new(
    scenario_runtime.config(), [<dope_core::driver::route::FrameworkTag<dope_core::driver::route::kind::Any> as dope_core::driver::route::Tag>::ROUTE],
);
        let scenario_result = dope_test::scope::Driver::new(scenario_runtime.config()).run(
            (),
            dope_test::scope::Run::new(|_, mut session| {
                let scenario_install = scenario_listener
                    .into_install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>(scenario_wire);
                let scenario_hash = dope_runtime::random::HashState::new(
                    &session.driver(),
                    dope_manifold::network::listener::Domain::for_listener(
                        <KeyTag<0> as dope_core::driver::route::Identity>::ID.raw(),
                    ),
                );
                let scenario_watch = dope_manifold::network::listener::Watch::new();
                let scenario_prepared = scenario_install
                    .prepare::<_, _, _>(scenario_hash, &mut session.driver())
                    .map_err(crate::common::scenario::case::Failure::Install)?;
                let scenario_native = scenario_prepared
                    .build(scenario_application, &scenario_watch, &mut session.driver())
                    .map_err(crate::common::scenario::case::Failure::Install)?;
                session
                    .with_quiesce(
                        &mut finish,
                        dope_manifold::app::Host::new(scenario_native),
                        std::time::Duration::from_secs(2),
                        |mut scenario_app| {
                            let addr = scenario_app
                                .inspect(|host| host.manifold(), |server| server.local_addr());
                            let mut _case =
                                crate::common::scenario::TcpCase::new(scenario_app, addr);
                            entered.set(true)
                        },
                    )
                    .map_err(crate::common::scenario::case::Failure::Application)
            }),
            |event| scenario_reports.push(event),
            crate::common::scenario::case::checked,
        );
        (scenario_result, scenario_reports)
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
