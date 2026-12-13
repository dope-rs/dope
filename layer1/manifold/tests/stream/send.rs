use dope_test::harness::Executor;
use dope_test::turn::Reach as _;
use {
    crate::common::{
        manifold::client::{
            self, Report,
            send::{Flight, Profile, QUEUED, reject::Reject},
            switch::terminal::queued,
        },
        scenario::case::Connector,
    },
    dope_core::{
        Backend,
        dope_sys::io::socket::option::Source as _,
        driver::route::{Id, KeyTag},
        executor::session::PROPAGATE,
    },
    dope_manifold::{
        app::env::Bundle,
        client::{close::Reason, deadline},
        network::{conn::egress, wire::Identity},
        service::bindings::failures,
    },
    dope_net::{
        link::egress::{Config, Credit},
        tcp::Tcp,
    },
    dope_test::{
        harness::{
            GUARD, peer,
            signals::{Gate, LocalGate, Progress as _},
        },
        turn,
    },
    o3::buffer::storage::Shared,
    std::{cell::Cell, net, rc::Rc, time::Duration},
};

type Env = Bundle<Tcp, Identity, Profile<2000>>;

#[test]
fn impossible_send() {
    let listener = peer::TcpAcceptor::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("listener");
    let address = listener.local_addr().expect("listener address");
    let state = LocalGate::new();
    let closed = state.handle();
    let reason = Cell::new(None);

    let audit = Rc::new(Report::default());

    let setup = Flight::connector(address).egress(Config::shared(Credit::fixed::<1, 1>()));
    let logic = audit.case(Reject {
        pending: Cell::new(false),
        closed,
        reason: &reason,
    });
    let (settings, plan, catalog) = setup
        .prepare::<KeyTag<0>, Env>()
        .expect("prepare actual client layout");

    Executor::audit(settings, [Id::fixed::<0>()], |session, domains, seed| {
        let host = Connector::build::<_, _, Env>(
            plan,
            catalog,
            logic,
            session.driver(),
            crate::common::route(seed),
            domains,
        )
        .expect("native preparation");
        PROPAGATE
            .run(session, host, Duration::from_secs(2), |case| {
                case.reach(&closed, 1);
            })
            .expect("application lifecycle")
    });

    audit.assert_idle();
    assert_eq!(closed.hits(), 1);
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
            let audit = Rc::new(Report::default());

            let payload = Flight::try_payload().expect("owned payload retains its allocation");
            let logic =
                audit.case(Flight::new(payload, canceled, closed, &reason).blocked(flushed));
            let (settings, plan, catalog) = Flight::connector(peer.addr())
                .egress(QUEUED)
                .prepare::<KeyTag<0>, Env>()
                .expect("prepare actual client layout");

            Executor::audit(settings, [Id::fixed::<0>()], |session, domains, seed| {
                let host = Connector::build::<_, _, Env>(
                    plan,
                    catalog,
                    logic,
                    session.driver(),
                    crate::common::route(seed),
                    domains,
                )
                .expect("native preparation");
                PROPAGATE
                    .run(session, host, Duration::from_secs(2), |case| {
                        case.reach(&flushed, 1);
                        assert_eq!(canceled.hits(), 0);
                        assert_eq!(closed.hits(), 0);
                        case.reach(&closed, 1)
                    })
                    .expect("application lifecycle")
            });

            assert!(matches!(audit.faults.values().as_deref(), Ok([])));
            assert_eq!(canceled.hits(), 1);
            assert_eq!(closed.hits(), 1);
            assert_eq!(reason.get(), Some(Reason::Timeout(deadline::Kind::Send)));
            peer.stop().expect("scripted peer");
        },
    )
    .expect("scripted peer");
}

#[test]
fn close_send() {
    for shutdown in [false, true] {
        retirement(shutdown, None);
        let reset = queued::State::try_reset().expect("receive reset");
        retirement(shutdown, Some(reset));
    }
}

#[test]
fn send_policy() {
    transmit::<true, true>();
    transmit::<false, false>();
    transmit::<false, true>();
}

fn retirement(shutdown: bool, fault: Option<Rc<queued::State>>) {
    use dope_manifold::{
        client::{close::LocalOrigin, session::ingress},
        service::sync,
    };

    use crate::common::manifold::listener::finish::close::wire;

    type Held = Bundle<Tcp, wire::Wire, Profile<100>>;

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
    let (config, plan, peers) = Flight::connector(address)
        .prepare::<KeyTag<0>, Held>()
        .expect("client layout");
    Executor::audit(config, [Id::fixed::<0>()], |runtime, domains, seed| {
        let payload = Shared::try_copy(b"x").expect("request payload");
        let app = audit.case(
            Flight::new(payload, canceled, closed, &reason).closing(ready, isolated, shutdown),
        );
        let wire = wire::Wire::waiting(entered.clone(), release.clone());
        {
            let host = plan
                .bind_local(wire, runtime.driver(), crate::common::route(seed), domains)
                .prepare::<_, _, _, sync::Preserve, _, Held, 1>(
                    ingress::Plan::none(),
                    failures::Root,
                    app,
                    peers,
                    runtime.driver(),
                )
                .expect("client installation");

            let result = PROPAGATE.run(
                runtime,
                queued::Host::install(host, fault.clone(), None),
                Duration::from_secs(2),
                |app| {
                    let bounded = turn::Harness::new(Duration::from_millis(500));
                    bounded.try_wait(app, &ready, 1).expect("connect");
                    if !shutdown {
                        bounded.try_wait(app, &closed, 1).expect("close");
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
    });
    assert_eq!(release.hits(), 0);
    assert_eq!(isolated.hits(), 1, "late close must preserve retirement");
    assert_eq!(canceled.hits(), 1, "retire the unsent payload exactly once");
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
        fault.assert_reset();
        let faults = audit.faults.values().expect("receive fault observations");
        assert!(
            matches!(&*faults, [client::Error::Receive(actual)] if *actual == fault.error),
            "finalized connection lost its exact receive error",
        );
    } else {
        assert_ne!(entered.hits(), 0, "retirement reaches the held wire");
        assert!(matches!(audit.faults.values().as_deref(), Ok([])));
    }
}

fn transmit<const TAKE: bool, const REPORT: bool>() {
    use dope_manifold::{client::conn, network::conn::event};
    use dope_test::harness::scenario;

    use crate::common::manifold::client::send::policy::{Event, Logic, Probe};

    let listener =
        peer::TcpAcceptor::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("reset listener");
    let address = listener.local_addr().expect("listener address");
    let (config, plan, peers) = Flight::connector(address)
        .egress(QUEUED)
        .prepare::<KeyTag<0>, Env>()
        .expect("client layout");
    Executor::audit(config, [Id::fixed::<0>()], |core, domains, seed| {
        let probe = Probe::default();
        let payload = Flight::try_payload().expect("owned payload retains its allocation");
        let native = Connector::build::<_, _, Env>(
            plan,
            peers,
            Logic::<TAKE, REPORT>::new(&probe, payload),
            core.driver(),
            crate::common::route(seed),
            domains,
        )
        .expect("client installation");
        PROPAGATE
            .run(core, native, scenario::TIMEOUT, |app| {
                let ready = turn::TEST.try_wait(app, &probe, 1);
                assert!(
                    ready.is_ok(),
                    "connect: {ready:?}; callbacks: {:?}",
                    probe.errors.values(),
                );
                let peer = listener
                    .accept_in(Some(scenario::TIMEOUT))
                    .expect("accept peer");
                peer.shutdown(net::Shutdown::Write).expect("receive EOF");
                let eof = turn::TEST.try_wait(app, &probe.eof, 1);
                assert!(
                    eof.is_ok(),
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
                let closed = turn::TEST.try_wait(app, &probe.closed, 1);
                assert!(
                    closed.is_ok(),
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
    });
}
