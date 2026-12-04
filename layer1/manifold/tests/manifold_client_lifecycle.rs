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
        executor::{Build as _, session},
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
            GUARD,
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
    let handler = Lifetime {
        audit: audit.clone(),

        ready,
        events: &events,
    };
    let (config, layout, catalog) = setup
        .prepare::<KeyTag<0>, Bundle<Tcp, Identity, Profile>>()
        .expect("prepare actual client layout");

    {
        let mut reports = Reports::new(config, [<KeyTag<0> as route::Tag>::ROUTE]);
        let output = ().run(
            config,
            (),
            (),
            &mut reports,
            |(), _, session| {
                let host = Connector::build::<KeyTag<0>, _, Bundle<Tcp, Identity, Profile>>(
                    layout,
                    catalog,
                    handler,
                    session.driver(),
                )
                .expect("native preparation");
                session::Session::run_for(session, host, Duration::from_secs(2), |case| {
                    fibers::TEST
                        .try_wait(case, &ready, 2)
                        .expect("progress wait")
                })
                .expect("application lifecycle")
            },
            |native| native.expect("native lifecycle"),
        );
        assert!(matches!(reports.events(), Ok([])), "{reports:?}");
        output
    };

    assert!(matches!(audit.values(),
        Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
    ));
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

    let setup =
        Connector::<CONNECTIONS>::new(address, Duration::from_millis(1), Duration::from_millis(1));
    let handler = Epoch::<true> {
        audit: audit.clone(),

        conn: ready.clone(),
        closed: closed.clone(),
    };
    let (config, layout, catalog) = setup
        .prepare::<KeyTag<0>, Bundle<Tcp, Identity, Balanced>>()
        .expect("prepare actual client layout");

    {
        let mut reports = Reports::new(config, [<KeyTag<0> as route::Tag>::ROUTE]);
        let output = ().run(
            config,
            (),
            (),
            &mut reports,
            |(), _, session| {
                let host = Connector::build::<KeyTag<0>, _, Bundle<Tcp, Identity, Balanced>>(
                    layout,
                    catalog,
                    handler,
                    session.driver(),
                )
                .expect("native preparation");
                session::Session::run_for(session, host, Duration::from_secs(2), |case| {
                    for (index, slot) in held.iter_mut().enumerate() {
                        fibers::TEST
                            .try_wait(case, &ready, index as u32 + 1)
                            .expect("connect");
                        *slot = Some(
                            listener
                                .accept_for(GUARD)
                                .expect("accept")
                                .expect("connected peer"),
                        );
                    }
                })
                .expect("application lifecycle")
            },
            |native| native.expect("native lifecycle"),
        );
        assert!(matches!(reports.events(), Ok([])), "{reports:?}");
        output
    };

    assert_eq!(closed.hits(), CONNECTIONS as u32);
    assert_eq!(ready.hits(), CONNECTIONS as u32);
    assert!(matches!(audit.values(),
        Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
    ));
    drop(held);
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
    ().run(
        config,
        (),
        (),
        &mut reports,
        |(), _, runtime| {
            let setup = Session::new(codec::Outbound);
            let hash = random::HashState::new(runtime.driver(), Domain::DEFAULT);
            let plan = plan.bind(Identity, hash);
            let lookup = Source {
                pending: pending.clone(),
                failures: Gate::new(),
            };
            let watch = Watch(Rc::new(Trace::new()));
            let at = runtime.driver().driver_ref().clock().now();
            let pool = plan
                .discover::<_, _, _, Replace, _, Bundle<Tcp, Identity, Balanced>, 1>(
                    ingress::Plan::none(),
                    failures::Root,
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
        let handler = Probe {
            audit: audit.clone(),

            timeout,
            peer: move |peer: socket::View<'_>, _: ready::Target<'_>| {
                assert_eq!(peer.into_std().expect("TCP peer address"), addr)
            },
            gate,
            start: Instant::now(),
            redial: &redial,
            rejected: (),
            expired: None,
        };
        let (config, layout, catalog) = setup
            .prepare::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
            .expect("prepare actual client layout");

        let waited = {
            let mut reports = Reports::new(config, [<KeyTag<0> as route::Tag>::ROUTE]);
            let output = ().run(
                config,
                (),
                (),
                &mut reports,
                |(), _, session| {
                    let host = Connector::build::<KeyTag<0>, _, Bundle<Tcp, Identity, Throughput>>(
                        layout,
                        catalog,
                        handler,
                        session.driver(),
                    )
                    .expect("native preparation");
                    session::Session::run_for(session, host, Duration::from_secs(2), |case| {
                        fibers::TEST.try_wait(case, &gate, 2)
                    })
                    .expect("application lifecycle")
                },
                |native| native.expect("native lifecycle"),
            );
            assert!(matches!(reports.events(), Ok([])), "{reports:?}");
            output
        };

        assert!(matches!(audit.values(),
            Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
        ));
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
