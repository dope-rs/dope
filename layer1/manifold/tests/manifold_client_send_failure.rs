use crate::common::manifold::client::{self, error};
use dope_core::executor::Build as _;
use dope_core::{Backend, dope_sys::io::socket::option::Source as _, executor::session::Session};
pub mod common;

use std::{cell::Cell, net, rc::Rc, time::Duration};

use dope_core::{
    Errno,
    driver::{
        route::{Id, KeyTag, Tag},
        settings::claim::Needs,
    },
};
use dope_manifold::network::connection::egress;
use dope_manifold::network::wire::Identity;
use dope_manifold::{
    app::env::Bundle,
    client::{close::Reason, deadline},
    service::bindings::failures,
};
use dope_net::{
    link::egress::{Config, Credit, Entries, Resident},
    tcp::Tcp,
};
use dope_runtime::random;
use dope_test::{
    fibers,
    harness::{
        GUARD,
        observe::Trace,
        peer,
        signals::{Gate, LocalGate, Progress as _},
    },
    reclaim::Reports,
};
use o3::buffer::storage::{self, Shared};

use crate::common::{
    contract::Report,
    manifold::client::send::{
        Flight, profile,
        reject::{self, Reject},
        wait::{self, PAYLOAD_BYTES},
    },
    scenario::case::Connector,
};

#[test]
fn impossible_send() {
    let listener = peer::TcpAcceptor::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("listener");
    let address = listener.local_addr().expect("listener address");
    let state = LocalGate::new();
    let closed = state.handle();
    let reason = Cell::new(None);

    let audit = Rc::new(Report::default());

    let setup =
        Connector::<{ reject::MAX }>::new(address, Duration::from_secs(1), Duration::from_secs(1))
            .egress(Config::shared(Credit::fixed::<1, 1>()));
    let logic = Reject {
        audit: audit.clone(),

        pending: Cell::new(false),
        closed,
        reason: &reason,
    };
    let (settings, plan, catalog) = setup
        .prepare::<KeyTag<0>, Bundle<Tcp, Identity, profile::Slow>>()
        .expect("prepare actual client layout");

    {
        let mut reports = Reports::new(settings, [<KeyTag<0> as Tag>::ROUTE]);
        let output = ().run(
            settings,
            (),
            (),
            &mut reports,
            |(), _, session| {
                let host = Connector::build::<KeyTag<0>, _, Bundle<Tcp, Identity, profile::Slow>>(
                    plan,
                    catalog,
                    logic,
                    session.driver(),
                )
                .expect("native preparation");
                Session::run_for(session, host, Duration::from_secs(2), |case| {
                    assert_eq!(
                        fibers::TEST
                            .try_wait(case, &closed, 1)
                            .expect("progress wait"),
                        fibers::Wait::Reached
                    );
                })
                .expect("application lifecycle")
            },
            |native| native.expect("native lifecycle"),
        );
        client::assert_reclaimed(&reports);
        output
    };

    audit.no_faults();
    assert_eq!(closed.hits(), 1);
    assert_eq!(
        (audit.sent.get(), audit.cancelled.get()),
        (Some(0), Some(0))
    );
    assert!(matches!(
        reason.get(),
        Some(Reason::Egress(egress::reserve::exact::Failure::Lane { .. }))
    ));
}

#[test]
fn flight_flushes_input() {
    peer::AcceptScript::with(
        |listener| {
            let stream = listener.accept().expect("scripted peer");
            let mut byte = [0; 1];
            assert_eq!(stream.peek(&mut byte).expect("native send began"), 1);
            stream.write_all(b"x").expect("write blocked input");
            assert!(matches!(
                listener.accept_for(GUARD),
                Err(peer::Error::Cancelled)
            ));
        },
        |peer| {
            let cancel = LocalGate::new();
            let canceled = cancel.handle();
            let state = LocalGate::new();
            let closed = state.handle();
            let input = LocalGate::new();
            let flushed = input.handle();
            let reason = Cell::new(None);
            let payload = (storage::Shared::try_from(&mut vec![0; PAYLOAD_BYTES]))
                .expect("owned payload retains its allocation");

            let audit = Rc::new(Report::default());

            let setup = Connector::<{ wait::MAX }>::new(
                peer.addr(),
                Duration::from_secs(1),
                Duration::from_secs(1),
            )
            .egress(Config::shared(Credit::new(
                Entries::new(4),
                Resident::new(PAYLOAD_BYTES as u32),
            )));
            let logic =
                Flight::new(payload, canceled, closed, &reason, audit.clone()).blocked(flushed);
            let (settings, plan, catalog) = setup
                .prepare::<KeyTag<0>, Bundle<Tcp, Identity, profile::Slow>>()
                .expect("prepare actual client layout");

            {
                let mut reports = Reports::new(settings, [<KeyTag<0> as Tag>::ROUTE]);
                let output = ().run(
                    settings,
                    (),
                    (),
                    &mut reports,
                    |(), _, session| {
                        let host = Connector::build::<
                            KeyTag<0>,
                            _,
                            Bundle<Tcp, Identity, profile::Slow>,
                        >(plan, catalog, logic, session.driver())
                        .expect("native preparation");
                        Session::run_for(session, host, Duration::from_secs(2), |case| {
                            assert_eq!(
                                fibers::TEST
                                    .try_wait(case, &flushed, 1)
                                    .expect("input flush wait"),
                                fibers::Wait::Reached
                            );
                            assert_eq!(canceled.hits(), 0);
                            assert_eq!(closed.hits(), 0);
                            assert_eq!(
                                fibers::TEST
                                    .try_wait(case, &closed, 1)
                                    .expect("progress wait"),
                                fibers::Wait::Reached
                            )
                        })
                        .expect("application lifecycle")
                    },
                    |native| native.expect("native lifecycle"),
                );
                client::assert_reclaimed(&reports);
                output
            };

            audit.no_faults();
            assert_eq!(canceled.hits(), 1);
            assert_eq!(closed.hits(), 1);
            assert!((reason.get()) == (Some(Reason::Timeout(deadline::Kind::Send))));
            peer.stop().expect("scripted peer");
        },
    )
    .expect("scripted peer");
}

#[test]
fn retire_keeps_deadline() {
    check_retirement(false, None);
}

#[test]
fn shutdown_keeps_deadline() {
    check_retirement(true, None);
}

#[test]
fn recv_error_after_close() {
    check_retirement(
        false,
        Some(Errno::try_from(libc::ECONNRESET).expect("receive reset errno")),
    );
}

#[test]
fn consume_before_close() {
    check_transmit::<true, true>();
}

#[test]
fn default_retains_transmit() {
    check_transmit::<false, false>();
}

#[test]
fn retain_once_before_close() {
    check_transmit::<false, true>();
}

fn check_retirement(shutdown: bool, fault: Option<Errno>) {
    use dope_core::io::event::batch;
    use dope_manifold::{
        client::{close::LocalOrigin, session::ingress},
        network::client::topology::plan,
        service::{Endpoint, Revision, Snapshot, health, sync},
    };

    use crate::common::manifold::{
        client::switch::terminal::queued, listener::finish::close::wire,
    };

    let listener = peer::TcpAcceptor::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("listener");
    let address = listener.local_addr().expect("listener address");
    let ready = LocalGate::new();
    let ready = ready.handle();
    let isolated = LocalGate::new();
    let isolated = isolated.handle();
    let canceled = LocalGate::new();
    let canceled = canceled.handle();
    let closed = LocalGate::new();
    let closed = closed.handle();
    let entered = Gate::new();
    let release = Gate::new();
    let reason = Cell::new(None);
    let audit = Rc::new(Report::default());
    let fault = fault.map(|error| {
        Rc::new(queued::State {
            error,
            queued: Gate::new(),
            cancelled_flow: Cell::new(None),
            events: Trace::new(),
        })
    });
    let plan = plan::Plan::<KeyTag<0>, 1>::new(
        1,
        plan::Spec::new(Duration::from_secs(1), Duration::from_secs(1)).expect("retry bounds"),
    )
    .expect("client layout");
    let runtime = match Needs::from_tree(&plan) {
        Ok(needs) => needs.resolve::<profile::Fast>(),
        Err(cause) => Err(cause),
    }
    .expect("client settings");
    let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>()]);
    ().run( runtime, (), (), &mut reports, |(), _, runtime| {
        let payload = Shared::try_copy(b"x").expect("request payload");
        let app = Flight::new(payload, canceled, closed, &reason, audit.clone()).closing(
            ready,
            isolated,
            shutdown,
        );
        let wire = wire::Wire::waiting(entered.clone(), release.clone());
        let hash = random::HashState::new(runtime.driver(), health::Domain::DEFAULT);
        let peers = Snapshot::from_one(Revision::new(1), Endpoint::new(address, address));
        {
            let host = plan
                .bind(wire, hash)
                .prepare::<_, _, _, sync::Preserve, _, Bundle<Tcp, wire::Wire, profile::Fast>, 1>(
                    ingress::Plan::none(),
                    failures::Root,
                    app,
                    peers,
                    runtime.driver(),
                )
                .expect("client installation");

            let result = Session::run_for(runtime,
                queued::Host {
                    inner: host,
                    state: fault.clone(),
                    renewal: None,
                    pending: None,
                },
                Duration::from_secs(2),
                |app| {
                    let bounded = fibers::Harness::new(Duration::from_millis(500));
                    assert_eq!(
                        bounded.try_wait(app, &ready, 1).expect("connect"),
                        fibers::Wait::Reached,
                    );
                    if !shutdown {
                        assert_eq!(
                            bounded.try_wait(app, &closed, 1).expect("close"),
                            fibers::Wait::Reached,
                            "client retirement lost its send deadline",
                        );
                    }
                },
            );
            assert!(
                result.is_ok(),
                "client shutdown lost its send deadline: {result:?}, closed={}, entered={}, reason={:?}",
                closed.hits(),
                entered.hits(),
                reason.get(),
            );
        }
    }, |native| native.expect("native lifecycle"));
    assert_eq!(release.hits(), 0);
    assert_eq!(isolated.hits(), 1, "late close must preserve retirement");
    assert_eq!(closed.hits(), 1);
    assert_eq!(
        reason.get(),
        Some(Reason::Local(if shutdown {
            LocalOrigin::RuntimeShutdown
        } else {
            LocalOrigin::ApiRequest
        }))
    );
    if let Some(fault) = fault {
        assert_eq!(fault.queued.hits(), 1);
        assert_eq!(fault.cancelled_flow.get(), Some(batch::Flow::Last));
        let faults = audit.faults.values().expect("receive fault observations");
        assert!(
            matches!(&*faults, [error::Error::Receive(actual)] if *actual == fault.error),
            "finalized connection lost its exact receive error",
        );
    } else {
        assert_ne!(entered.hits(), 0, "retirement reaches the held wire");
        audit.no_faults();
    }
    assert!(reports.events().expect("reclaimed events").is_empty());
}

fn check_transmit<const TAKE: bool, const REPORT: bool>() {
    use dope_core::driver::settings::claim::Needs;
    use dope_manifold::{
        client::{conn, session::ingress},
        network::{client::topology::plan, connection::event},
        service::{Endpoint, Revision, Snapshot, bindings::failures, health, sync},
    };
    use dope_runtime::random::HashState;
    use dope_test::harness::scenario;

    use crate::common::manifold::client::send::policy::{Event, Logic, Probe};

    let listener =
        peer::TcpAcceptor::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("reset listener");
    let address = listener.local_addr().expect("listener address");
    let plan = plan::Plan::<KeyTag<0>, 1>::new(
        1,
        plan::Spec::new(Duration::from_secs(1), Duration::from_secs(1)).expect("retry bounds"),
    )
    .expect("client layout");
    let config = Needs::from_tree(&plan)
        .expect("client claims")
        .resolve::<profile::Slow>()
        .expect("client settings");
    let mut reports = Reports::<_>::new(config, [Id::fixed::<0>()]);
    ().run(
        config,
        (),
        (),
        &mut reports,
        |(), _, core| {
            let probe = Probe::default();
            let hash = HashState::new(core.driver(), health::Domain::DEFAULT);
            let peers = Snapshot::from_one(Revision::new(1), Endpoint::new(address, address));
            let native = plan
                .bind(Identity, hash)
                .prepare::<_, _, _, sync::Preserve, _, Bundle<Tcp, Identity, profile::Slow>, 1>(
                    ingress::Plan::none(),
                    failures::Root,
                    Logic::<TAKE, REPORT>::new(
                        &probe,
                        Shared::try_copy(b"x").expect("send payload"),
                    ),
                    peers,
                    core.driver(),
                )
                .expect("client installation");
            Session::run_for(core, native, scenario::TIMEOUT, |app| {
                let ready = fibers::TEST.try_wait(app, &probe, 1);
                assert!(
                    matches!(ready, Ok(fibers::Wait::Reached)),
                    "connect: {ready:?}; callbacks: {:?}",
                    probe.errors.values(),
                );
                let peer = listener
                    .accept_for(scenario::TIMEOUT)
                    .expect("accept peer")
                    .expect("connected peer");
                peer.shutdown(net::Shutdown::Write).expect("receive EOF");
                let eof = fibers::TEST.try_wait(app, &probe.eof, 1);
                assert!(
                    matches!(eof, Ok(fibers::Wait::Reached)),
                    "EOF: {eof:?}; callbacks: {:?}",
                    probe.errors.values(),
                );
                Backend::reset::<peer::Error>(&peer).expect("reset on close");
                drop(peer);
                probe.release.hit();
                probe
                    .target
                    .get()
                    .expect("connected readiness target")
                    .wake();
                let closed = fibers::TEST.try_wait(app, &probe.closed, 1);
                assert!(
                    matches!(closed, Ok(fibers::Wait::Reached)),
                    "retirement: {closed:?}; callbacks: {:?}",
                    probe.errors.values(),
                );
            })
            .expect("client lifecycle");
            let errors = probe.errors.values().expect("callback observations");
            assert!(errors.is_empty(), "{errors:?}");
            let events = probe.events.values().expect("lifecycle observations");
            let id = probe.connection.get().expect("connected generation");
            assert!(matches!(events.first(), Some(Event::Connected(None))));
            for event in &*events {
                match event {
                    Event::Connected(previous) => assert!(previous.is_none()),
                    Event::Sent(pending) => assert!(*pending == egress::Pending::Absent),
                    Event::Eof(target) => assert!(target.is_some()),
                    Event::Quiesce(actual) => assert_eq!(*actual, id),
                    _ => {}
                }
            }
            let failure = events
                .iter()
                .find_map(|event| match event {
                    Event::Offered(_, failure) | Event::Closed(_, _, Some(failure), _) => {
                        Some(*failure)
                    }
                    _ => None,
                })
                .expect("exact send failure");
            assert!(
                matches!(failure, conn::Transmit::Io(event::SendFailure::Queued(error))
                    if error.is_pipe() || error.is_reset()),
                "unexpected native send failure: {failure:?}",
            );
            let expected = [
                REPORT.then_some(Event::Offered(id, failure)),
                Some(Event::Quarantine(id, Reason::Transport)),
                Some(Event::Cleared(id, 0)),
                Some(Event::Cleared(id, 1)),
                Some(Event::Cleared(id, 2)),
                Some(Event::Closed(
                    id,
                    Reason::Transport,
                    (!(REPORT && TAKE)).then_some(failure),
                    if REPORT { 0 } else { 2 },
                )),
            ];
            assert!(
                events
                    .iter()
                    .filter(|event| matches!(
                        event,
                        Event::Offered(..)
                            | Event::Quarantine(..)
                            | Event::Cleared(..)
                            | Event::Closed(..)
                    ))
                    .eq(expected.iter().flatten()),
                "exact close order and diagnostic ownership"
            );
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(reports.events().expect("reclaimed events").is_empty());
}
