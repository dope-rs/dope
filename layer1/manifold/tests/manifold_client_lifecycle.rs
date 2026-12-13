use dope_test::harness::Executor;
use {
    crate::common::{
        contract::codec::Pending,
        manifold::client::{
            Case, Report,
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
            route::{Id, KeyTag},
            schedule::ready,
            settings,
        },
        executor::session,
        io::socket,
    },
    dope_manifold::{
        app::env::Bundle,
        client::{
            app::{Connected, connect::Full, failure::Observed, request::Disabled},
            close::Reason,
            deadline,
            session::Parser,
        },
        network::wire::Identity,
        service::bindings::failures,
        timing::{self, Balanced, Throughput},
    },
    dope_net::tcp::Tcp,
    dope_test::{
        harness::{
            observe::Trace,
            peer,
            signals::{Gate, LocalGate, Progress},
        },
        reclaim::Reports,
        turn,
    },
    std::{
        cell::Cell,
        net,
        rc::Rc,
        time::{Duration, Instant},
    },
};

pub mod common;

fn run<P, S, const N: usize>(
    setup: Connector<N>,
    state: S,
    gate: &impl Progress,
    want: u32,
) -> Result<(), turn::Run>
where
    P: settings::Profile + timing::Policy,
    for<'d> Case<S>: Parser<'d, 'd, Identity, Codec = Pending>
        + Connected<'d, 'd, Identity, Connect = Full, Failure = Observed, Requests = Disabled>,
{
    let audit = Rc::new(Report::default());
    let (config, layout, catalog) = setup
        .prepare::<KeyTag<0>, Bundle<Tcp, Identity, P>>()
        .expect("client layout");
    let mut reports = Reports::new(config, [Id::fixed::<0>()]);
    let result = Executor((), config)
        .try_run(&mut reports, |session, domains, seed| {
            let host = Connector::build::<KeyTag<0>, _, Bundle<Tcp, Identity, P>>(
                layout,
                catalog,
                audit.case(state),
                session.driver(),
                common::route(seed),
                domains,
            )
            .expect("native preparation");
            session::PROPAGATE
                .run(session, host, Duration::from_secs(2), |case| {
                    turn::TEST.try_wait(case, gate, want)
                })
                .expect("application lifecycle")
        })
        .expect("native lifecycle");
    reports.assert_empty();
    audit.assert_idle();
    result
}

#[test]
fn age_timeout_is_typed() {
    let server = peer::TcpAcceptor::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("bind peers");
    let addr = server.local_addr().expect("peer address");
    let ready_g = LocalGate::new();
    let ready = ready_g.handle();
    let events = Trace::<lifetime::Event, 16>::new();

    let setup = Connector::<{ lifetime::MAX }>::new(
        addr,
        Duration::from_millis(20),
        Duration::from_millis(200),
    )
    .lifetime(LIMIT);
    let handler = Lifetime {
        ready,
        events: &events,
    };
    run::<Profile, _, _>(setup, handler, &ready, 2).expect("lifetime redial");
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

    let setup =
        Connector::<CONNECTIONS>::new(address, Duration::from_millis(1), Duration::from_millis(1));
    let handler = Epoch::<true> {
        conn: ready.clone(),
        closed: closed.clone(),
    };
    run::<Balanced, _, _>(setup, handler, &ready, CONNECTIONS as u32).expect("all peers connected");

    assert_eq!(closed.hits(), CONNECTIONS as u32);
    assert_eq!(ready.hits(), CONNECTIONS as u32);
}

#[test]
fn shutdown_skips_discovery() {
    use dope_core::driver::schedule;
    use dope_manifold::{
        client::session::ingress,
        network::client::topology::plan::{Plan, Spec},
        service::{Endpoint, Revision, Snapshot, sync::Replace},
    };

    use crate::common::{
        contract::codec,
        manifold::client::{
            Configure as _,
            finish::close::{
                members::{Source, Watch},
                observe::Session,
            },
            side::driver::Driver,
        },
    };

    let plan = Plan::<KeyTag<0>, { schedule::LIMIT + 2 }>::new(
        schedule::LIMIT + 2,
        Spec::new(Duration::from_secs(1), Duration::from_secs(1)).expect("retry bounds"),
    )
    .expect("empty connection capacity");
    let config = plan.configured().expect("client resources");
    let pending = Rc::new(Cell::new(None));
    Executor::audit(config, [Id::fixed::<0>()], |runtime, domains, seed| {
        let setup = Session::new(codec::Outbound);
        let plan = plan.bind_local(Identity, runtime.driver(), common::route(seed), domains);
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
        let snapshot = Snapshot::<Endpoint<u32, net::SocketAddr>, 1>::empty(Revision::new(1));
        session::PROPAGATE
            .run(
                runtime,
                Driver::limited(pool),
                (at.into(), Duration::from_secs(2)),
                |_| pending.set(Some(snapshot)),
            )
            .expect("shutdown completes with ready discovery");
    });
    assert!(pending.take().is_some(), "shutdown preserves source work");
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
        let setup = Connector::<{ probe::MAX }>::new(addr, REDIAL_BACKOFF, REDIAL_BACKOFF);
        let handler = Probe {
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
        let waited = run::<Throughput, _, _>(setup, handler, &gate, 2);
        if let Some(timeout) = timeout {
            waited.expect("wait for liveness scenario");
            assert_eq!(gate.hits(), 2);
            let dt = redial.get().expect("must reconnect after silence");
            assert!(dt >= timeout.get() - Duration::from_millis(30));
            assert!(dt < timeout.get() * 8, "reconnect at {dt:?}");
        } else {
            assert!(matches!(waited, Err(turn::Run::Deadline)), "{waited:?}");
            assert_eq!(gate.hits(), 1);
            assert_eq!(redial.get(), None);
        }
    }
}
