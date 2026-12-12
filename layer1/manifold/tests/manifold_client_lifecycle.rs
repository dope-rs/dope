use dope_test::harness::Executor;
use {
    crate::common::{
        manifold::client::{
            Report,
            finish::{
                close::Epoch,
                lifetime::{self, LIMIT, Lifetime, Profile},
                shutdown::CONNECTIONS,
            },
            probe::{self, IDLE_TIMEOUT, Probe, REDIAL_BACKOFF},
        },
        scenario::case::Connector,
    },
    dope_core::{
        driver::{
            route::{self, Id, KeyTag},
            schedule::ready,
        },
        executor::session,
        io::socket,
    },
    dope_manifold::{
        app::env::Bundle,
        client::{close::Reason, deadline},
        network::wire::Identity,
        service::bindings::failures,
        timing::{Balanced, Throughput},
    },
    dope_net::tcp::Tcp,
    dope_runtime::random,
    dope_test::{
        fibers,
        harness::{
            observe::Trace,
            peer,
            signals::{Gate, LocalGate, Progress as _},
        },
        reclaim::Reports,
    },
    std::{
        cell::Cell,
        net,
        rc::Rc,
        time::{Duration, Instant},
    },
};

pub mod common;
use dope_test::fibers::Reach as _;

#[test]
fn age_timeout_is_typed() {
    let server = peer::TcpAcceptor::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("bind peers");
    let addr = server.local_addr().expect("peer address");
    let ready_g = LocalGate::new();
    let ready = ready_g.handle();
    let events = Trace::<lifetime::Event, 16>::new();
    let audit = Rc::new(Report::default());

    let setup = Connector::<{ lifetime::MAX }>::new(
        addr,
        Duration::from_millis(20),
        Duration::from_millis(200),
    )
    .lifetime(LIMIT);
    let handler = audit.case(Lifetime {
        ready,
        events: &events,
    });
    let (config, layout, catalog) = setup
        .prepare::<KeyTag<0>, Bundle<Tcp, Identity, Profile>>()
        .expect("prepare actual client layout");

    {
        Executor::audit(
            config,
            [<KeyTag<0> as route::Tag>::ROUTE],
            |session, domains, seed| {
                let host = Connector::build::<KeyTag<0>, _, Bundle<Tcp, Identity, Profile>>(
                    layout,
                    catalog,
                    handler,
                    session.driver(),
                    common::route(seed),
                    domains,
                )
                .expect("native preparation");
                session::PROPAGATE
                    .run(session, host, Duration::from_secs(2), |case| {
                        case.reach(&ready, 2)
                    })
                    .expect("application lifecycle")
            },
        );
    }

    audit.assert_idle();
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
    peer::TcpScript::with_many::<CONNECTIONS, _>(
        |held| {
            for stream in held {
                assert_eq!(stream.read(&mut [0]).expect("peer shutdown"), 0);
            }
        },
        |peers| {
            drain_at(peers.addr());
            peers.finish().expect("all peers closed");
        },
    )
    .expect("listener");
}

fn drain_at(address: net::SocketAddr) {
    let ready = Gate::new();
    let closed = Gate::new();
    let audit = Rc::new(Report::default());

    let setup =
        Connector::<CONNECTIONS>::new(address, Duration::from_millis(1), Duration::from_millis(1));
    let handler = audit.case(Epoch::<true> {
        conn: ready.clone(),
        closed: closed.clone(),
    });
    let (config, layout, catalog) = setup
        .prepare::<KeyTag<0>, Bundle<Tcp, Identity, Balanced>>()
        .expect("prepare actual client layout");

    {
        Executor::audit(
            config,
            [<KeyTag<0> as route::Tag>::ROUTE],
            |session, domains, seed| {
                let host = Connector::build::<KeyTag<0>, _, Bundle<Tcp, Identity, Balanced>>(
                    layout,
                    catalog,
                    handler,
                    session.driver(),
                    common::route(seed),
                    domains,
                )
                .expect("native preparation");
                session::PROPAGATE
                    .run(session, host, Duration::from_secs(2), |case| {
                        case.reach(&ready, CONNECTIONS as u32);
                    })
                    .expect("application lifecycle")
            },
        );
    }

    assert_eq!(closed.hits(), CONNECTIONS as u32);
    assert_eq!(ready.hits(), CONNECTIONS as u32);
    audit.assert_idle();
}

#[test]
fn shutdown_skips_discovery() {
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
            side::Limited,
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
    Executor((), config)
        .try_run(&mut reports, |runtime, domains, seed| {
            let (origin, leaf) = common::route(seed).split();
            let setup = Session::new(codec::Outbound);
            let hash = random::HashState::new(runtime.driver(), Domain::DEFAULT);
            let plan = plan.bind(Identity, hash, origin, leaf, domains);
            let lookup = Source {
                pending: pending.clone(),
                failures: Gate::new(),
            };
            let watch = Watch(Rc::new(Trace::new()));
            let at = runtime.driver().driver_ref().clock().now();
            let pool = plan
                .prepare::<_, _, _, Replace, _, Bundle<Tcp, Identity, Balanced>, 1>(
                    ingress::Plan::none(),
                    failures::Root,
                    setup,
                    (),
                    runtime.driver(),
                )
                .expect("install discovery connector");
            let pool = pool.discover(lookup, watch, at);
            let now = runtime.driver().driver_ref().clock().now();
            let snapshot = Snapshot::<Endpoint<u32, net::SocketAddr>, 1>::empty(Revision::new(1));
            session::PROPAGATE
                .run(
                    runtime,
                    Limited { inner: pool },
                    (now.into(), Duration::from_secs(2)),
                    |_| pending.set(Some(snapshot)),
                )
                .expect("shutdown completes with ready discovery");
        })
        .expect("native lifecycle");
    assert!(pending.take().is_some(), "shutdown preserves source work");
    reports.assert_empty();
}

#[test]
fn idle_timeout_redials() {
    for timeout in [Some(IDLE_TIMEOUT), None] {
        let listener =
            peer::TcpAcceptor::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("listener");
        let addr = listener.local_addr().expect("listener address");
        let gate_g = LocalGate::new();
        let gate = gate_g.handle();
        let redial = Cell::new(None);
        let audit = Rc::new(Report::default());

        let setup = Connector::<{ probe::MAX }>::new(addr, REDIAL_BACKOFF, REDIAL_BACKOFF);
        let handler = audit.case(Probe {
            timeout,
            peer: move |peer: socket::View<'_>, _: ready::Target<'_>| {
                assert_eq!(peer.into_std().expect("TCP peer address"), addr)
            },
            gate,
            start: Instant::now(),
            redial: &redial,
            rejected: (),
            expired: None,
        });
        let (config, layout, catalog) = setup
            .prepare::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
            .expect("prepare actual client layout");

        let waited = {
            let mut reports = Reports::new(config, [<KeyTag<0> as route::Tag>::ROUTE]);
            let output = Executor((), config)
                .try_run(&mut reports, |session, domains, seed| {
                    let host = Connector::build::<KeyTag<0>, _, Bundle<Tcp, Identity, Throughput>>(
                        layout,
                        catalog,
                        handler,
                        session.driver(),
                        common::route(seed),
                        domains,
                    )
                    .expect("native preparation");
                    session::PROPAGATE
                        .run(session, host, Duration::from_secs(2), |case| {
                            fibers::TEST.try_wait(case, &gate, 2)
                        })
                        .expect("application lifecycle")
                })
                .expect("native lifecycle");
            reports.assert_empty();
            output
        };

        audit.assert_idle();
        if let Some(timeout) = timeout {
            waited.expect("wait for liveness scenario");
            assert_eq!(gate.hits(), 2);
            let dt = redial.get().expect("must reconnect after silence");
            assert!(dt >= timeout.get() - Duration::from_millis(30));
            assert!(dt < timeout.get() * 8, "reconnect at {dt:?}");
        } else {
            assert!(matches!(waited, Err(fibers::Run::Deadline)), "{waited:?}");
            assert_eq!(gate.hits(), 1);
            assert_eq!(redial.get(), None);
        }
    }
}
