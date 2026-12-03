use dope_core::executor::{Build as _, session};
pub mod common;

use std::{
    cell::Cell,
    net,
    rc::Rc,
    time::{Duration, Instant},
};

use dope_core::{
    driver::{
        route::{Id, KeyTag},
        schedule::ready,
    },
    io::socket,
};
use dope_manifold::network::wire::Identity;
use dope_manifold::{
    app::env::Bundle,
    client::{close::Reason, deadline},
    timing::{Balanced, Throughput},
};
use dope_net::tcp::Tcp;
use dope_test::{
    fibers,
    fibers::Wait,
    harness::{
        GUARD,
        observe::Trace,
        peer,
        signals::{Gate, LocalGate, Progress as _},
    },
    reclaim::Reports,
};

use crate::common::{
    contract::Report,
    manifold::client::{
        finish::{
            lifetime::{self, LIMIT, Lifetime, Profile},
            shutdown::{CONNECTIONS, Shutdown},
        },
        probe::{self, IDLE_TIMEOUT, Probe, REDIAL_BACKOFF},
    },
    scenario::case::Connector,
};

#[test]
fn age_timeout_is_typed() {
    let server = peer::TcpAcceptor::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("bind peers");
    let addr = server.local_addr().expect("peer address");
    let ready_g = LocalGate::new();
    let ready = ready_g.handle();
    let events = Trace::<lifetime::Event, 16>::new();
    let audit = Rc::new(Report::default());

    let scenario_connector = Connector::<{ lifetime::MAX }>::new(
        addr,
        Duration::from_millis(20),
        Duration::from_millis(200),
    )
    .lifetime(LIMIT);
    let scenario_application = Lifetime {
        audit: audit.clone(),

        ready,
        events: &events,
    };
    let (scenario_runtime, scenario_plan, scenario_catalog) = scenario_connector
        .prepare::<KeyTag<0>, Bundle<Tcp, Identity, Profile>>()
        .expect("prepare actual client layout");

    {
        let mut reports = dope_test::reclaim::Reports::new(
            scenario_runtime,
            [<KeyTag<0> as dope_core::driver::route::Tag>::ROUTE],
        );
        let output = ().run(
            scenario_runtime,
            (),
            (),
            &mut reports,
            |(), _, session| {
                let scenario_host =
                    Connector::build::<KeyTag<0>, _, Bundle<Tcp, Identity, Profile>>(
                        scenario_plan,
                        scenario_catalog,
                        scenario_application,
                        session.driver(),
                    )
                    .expect("native preparation");
                session::Session::run_for(
                    session,
                    scenario_host,
                    std::time::Duration::from_secs(2),
                    |case| {
                        assert_eq!(
                            dope_test::fibers::TEST
                                .try_wait(case, &ready, 2)
                                .expect("progress wait"),
                            fibers::Wait::Reached
                        )
                    },
                )
                .expect("application lifecycle")
            },
            |native| native.expect("native lifecycle"),
        );
        crate::common::manifold::client::assert_reclaimed(&reports);
        output
    };

    audit.checked((0, 0));
    assert_eq!(ready.hits(), 2);
    let events = events.values().expect("lifetime lifecycle observations");
    assert!(
        matches!(events.as_ref(), [
                    lifetime::Event::Connected(Some(first)),
                    lifetime::Event::Quarantined(1),
                    lifetime::Event::Closed(Reason::Timeout(deadline::Kind::Lifetime)),
                    lifetime::Event::Connected(Some(second)),
                    lifetime::Event::Quarantined(2),
                    lifetime::Event::Closed(_),
                ] if first.is_none_or(|left| left <= LIMIT.get()) && second.is_none_or(|left| left <= LIMIT.get())),
        "{events:?}"
    );
}

#[test]
fn drains_over_turn_limit() {
    let listener = peer::TcpAcceptor::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("listener");
    let address = listener.local_addr().expect("listener address");
    let mut held = [const { None }; CONNECTIONS];
    let ready = Gate::new();
    let closed = Gate::new();
    let audit = Rc::new(Report::default());

    let scenario_connector =
        Connector::<CONNECTIONS>::new(address, Duration::from_millis(1), Duration::from_millis(1));
    let scenario_application = Shutdown {
        audit: audit.clone(),

        conn: ready.clone(),
        closed: closed.clone(),
    };
    let (scenario_runtime, scenario_plan, scenario_catalog) = scenario_connector
        .prepare::<KeyTag<0>, Bundle<Tcp, Identity, Balanced>>()
        .expect("prepare actual client layout");

    {
        let mut reports = dope_test::reclaim::Reports::new(
            scenario_runtime,
            [<KeyTag<0> as dope_core::driver::route::Tag>::ROUTE],
        );
        let output = ().run(
            scenario_runtime,
            (),
            (),
            &mut reports,
            |(), _, session| {
                let scenario_host =
                    Connector::build::<KeyTag<0>, _, Bundle<Tcp, Identity, Balanced>>(
                        scenario_plan,
                        scenario_catalog,
                        scenario_application,
                        session.driver(),
                    )
                    .expect("native preparation");
                session::Session::run_for(
                    session,
                    scenario_host,
                    std::time::Duration::from_secs(2),
                    |case| {
                        for (index, slot) in held.iter_mut().enumerate() {
                            assert_eq!(
                                dope_test::fibers::TEST
                                    .try_wait(case, &ready, index as u32 + 1)
                                    .expect("connect"),
                                fibers::Wait::Reached
                            );
                            *slot = Some(
                                listener
                                    .accept_for(GUARD)
                                    .expect("accept")
                                    .expect("connected peer"),
                            );
                        }
                    },
                )
                .expect("application lifecycle")
            },
            |native| native.expect("native lifecycle"),
        );
        crate::common::manifold::client::assert_reclaimed(&reports);
        output
    };

    assert_eq!(closed.hits(), CONNECTIONS as u32);
    assert_eq!(ready.hits(), CONNECTIONS as u32);
    audit.checked((0, 0));
    drop(held);
}

#[test]
fn shutdown_does_not_poll_ready_discovery() {
    use dope_core::driver::schedule;
    use dope_manifold::{
        client::session::ingress,
        network::client::topology::plan::{Plan, Spec},
        service::{Endpoint, Revision, Snapshot, health::Domain, sync::Replace},
    };

    use crate::common::{
        contract::codec,
        manifold::client::{
            Configure as _,
            finish::close::{
                members::{Source, Watch},
                observe::Session,
            },
            side::limited::Limited,
        },
    };

    let plan = Plan::<KeyTag<0>, { schedule::LIMIT + 2 }>::new(
        schedule::LIMIT + 2,
        Spec::new(Duration::from_secs(1), Duration::from_secs(1)).expect("retry bounds"),
    )
    .expect("empty connection capacity");
    let config = plan.configured().expect("client resources");
    let mut reports = Reports::<_>::new(config, [Id::fixed::<0>()]);
    let pending = Rc::new(Cell::new(None));
    ().run(
        config,
        (),
        (),
        &mut reports,
        |(), _, runtime| {
            let setup = Session::new(codec::Outbound);
            let hash = dope_runtime::random::HashState::new(runtime.driver(), Domain::DEFAULT);
            let plan = plan.bind(Identity, hash);
            let lookup = Source {
                pending: pending.clone(),
                failures: Gate::new(),
            };
            let watch = Watch(Rc::new(Trace::new()));
            let at = runtime.driver().driver_ref().clock().now();
            let pool = plan
                .prepare_discovery::<_, _, _, Replace, _, Bundle<Tcp, Identity, Balanced>, 1>(
                    ingress::Plan::none(),
                    dope_manifold::service::bindings::failures::Root,
                    setup,
                    runtime.driver(),
                )
                .expect("install discovery connector");
            let pool = pool.discover(lookup, watch, at);
            let now = runtime.driver().driver_ref().clock().now();
            let snapshot = Snapshot::<Endpoint<u32, net::SocketAddr>, 1>::empty(Revision::new(1));
            session::Session::run_at(
                runtime,
                Limited { inner: pool },
                now.into(),
                Duration::from_secs(2),
                |_| pending.set(Some(snapshot)),
            )
            .expect("shutdown completes with ready discovery");
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(pending.take().is_some(), "shutdown preserves source work");
    assert!(matches!(reports.events(), Ok(events) if events.is_empty()));
}

#[test]
fn idle_timeout_controls_redial() {
    for timeout in [Some(IDLE_TIMEOUT), None] {
        let listener =
            peer::TcpAcceptor::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("listener");
        let addr = listener.local_addr().expect("listener address");
        let gate_g = LocalGate::new();
        let gate = gate_g.handle();
        let redial = Cell::new(None);
        let audit = Rc::new(Report::default());

        let scenario_connector =
            Connector::<{ probe::MAX }>::new(addr, REDIAL_BACKOFF, REDIAL_BACKOFF);
        let scenario_application = Probe {
            audit: audit.clone(),

            timeout,
            peer: move |peer: socket::View<'_>, _: ready::Target<'_>| {
                assert_eq!(peer.into_std().expect("TCP peer address"), addr)
            },
            gate,
            start: Instant::now(),
            redial: &redial,
            rejected: None,
            expired: None,
        };
        let (scenario_runtime, scenario_plan, scenario_catalog) = scenario_connector
            .prepare::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
            .expect("prepare actual client layout");

        let reached = {
            let mut reports = dope_test::reclaim::Reports::new(
                scenario_runtime,
                [<KeyTag<0> as dope_core::driver::route::Tag>::ROUTE],
            );
            let output = ().run(
                scenario_runtime,
                (),
                (),
                &mut reports,
                |(), _, session| {
                    let scenario_host =
                        Connector::build::<KeyTag<0>, _, Bundle<Tcp, Identity, Throughput>>(
                            scenario_plan,
                            scenario_catalog,
                            scenario_application,
                            session.driver(),
                        )
                        .expect("native preparation");
                    session::Session::run_for(
                        session,
                        scenario_host,
                        std::time::Duration::from_secs(2),
                        |case| dope_test::fibers::TEST.try_wait(case, &gate, 2),
                    )
                    .expect("application lifecycle")
                },
                |native| native.expect("native lifecycle"),
            );
            crate::common::manifold::client::assert_reclaimed(&reports);
            output
        }
        .expect("wait for liveness scenario");

        audit.checked((0, 0));
        if let Some(timeout) = timeout {
            assert_eq!(reached, Wait::Reached);
            assert_eq!(gate.hits(), 2);
            let dt = redial.get().expect("must reconnect after silence");
            assert!(dt >= timeout.get() - Duration::from_millis(30));
            assert!(dt < timeout.get() * 8, "reconnect at {dt:?}");
        } else {
            assert_eq!(reached, Wait::Deadline);
            assert_eq!(gate.hits(), 1);
            assert_eq!(redial.get(), None);
        }
    }
}
