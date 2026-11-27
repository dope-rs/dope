pub mod common;

use std::{cell::Cell, net::SocketAddr, rc::Rc, time::Duration};

use common::manifold::listener::reached;
use common::{
    manifold::{
        Pattern,
        listener::{
            coupled::QUEUED_BODY,
            egress::{App as Egress, Event},
            finish::{
                close::host,
                drain::Drain,
                teardown::{App, Teardown, try_config},
            },
            trace::One,
        },
    },
    scenario::{Runtime, app::Empty, case::listener::Listener},
};
use dope_core::{
    Backend,
    dope_sys::io::socket::accept::Source,
    driver::{
        route::{FrameworkTag, KeyTag, Tag, kind, table::conn::Capacity},
        schedule,
    },
    io::{
        Reclaimed,
        event::{batch::Flow, net::accept::Failure},
        socket::Backlog,
    },
};
use dope_manifold::{
    app::{Host, env::Bundle},
    network::listener::{self, Domain, config, handler},
    timing::Throughput,
};
use dope_manifold::network::connection::egress;
use dope_net::tcp::Tcp;
use dope_manifold::network::wire::{Identity, domain};
use dope_runtime::executor::{
    drive,
    session::{self, Completion},
};
use dope_test::{
    fibers::{self, Wait},
    harness::{
        GUARD,
        observe::Trace,
        peer::Peer,
        signals::{Gate, LocalGate, Progress as _},
    },
    reclaim::Reports,
};

#[test]
fn forced_releases_direct_owner() {
    let cfg = config::Prepared::<Tcp> {
        connections: Capacity::fixed::<4>(),
        per_ip: None,
        direct_flights: 1.into(),
        bind: SocketAddr::from(([127, 0, 0, 1], 0)),
        backlog: Backlog::fixed::<16>(),
        stream: dope_net::tcp::StreamConfig {
            send_buffer_size: Some(
                dope_core::io::socket::option::Buffer::try_from(1024_usize).expect("socket buffer"),
            ),
            ..Default::default()
        },
        transport: Default::default(),
        egress: dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::fixed::<0, 0>()),
    };
    let driver = try_config(cfg.connections()).expect("listener settings");
    let mut finish = Completion::new();
    let admitted = Gate::new();
    let released = Gate::new();
    let returned = Gate::new();
    let events = Rc::new(Trace::new());
    dope_test::scope::Driver::new(driver).run(
        (),
        dope_test::scope::Run::new(|_, mut session| {
            let hash = dope_runtime::random::HashState::new(&session.driver(), Domain::DEFAULT);
            {
                let install =
                    listener::Install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>::new(
                        cfg,
                        domain::Local::new(Identity),
                    );
                let app = Egress {
                    response: &QUEUED_BODY,
                    admitted: admitted.clone(),
                    closed: Gate::new(),
                    released: released.clone(),
                    returned: returned.clone(),
                    retired: Gate::new(),
                    abort: false,
                    events: Rc::clone(&events),
                };
                let watch = listener::Watch::new();
                let prepared = install
                    .prepare::<_, _, _>(hash, &mut session.driver())
                    .expect("install listener");
                let listener = prepared
                    .build(app, &watch, &mut session.driver())
                    .expect("install listener");

                let peer = Peer::at(listener.local_addr())
                    .try_connect()
                    .expect("connect peer");
                peer.write_all(b"request").expect("write request");
                let result = session.with_quiesce(
                    &mut finish,
                    Host::new(listener),
                    Duration::ZERO,
                    |mut app| {
                        reached(
                            fibers::TEST.try_wait(&mut app, &admitted, 1),
                            admitted.hits(),
                            1,
                        );
                        assert_eq!((returned.hits(), released.hits()), (0, 0));
                    },
                );
                assert!(matches!(
                    result,
                    Err(session::Error::Quiesce {
                        output: (),
                        drive: drive::Error::QuiescenceTimeout,
                        disarm: None,
                    })
                ));
                drop(peer);
            };
        }),
        |_| {},
        crate::common::scenario::case::checked,
    );
    assert_eq!((returned.hits(), released.hits()), (1, 1));
    assert!(matches!(&*events.values().expect("release events"), [
        Event::Chunk(_, _),
        Event::Admitted(_, _, _, _),
        Event::Released(_, body, 0, handler::Disposition::Closed),
    ] if body == &QUEUED_BODY));
}

#[test]
fn forced_detaches_credit() {
    let cfg = config::Prepared::<Tcp> {
        connections: Capacity::fixed::<8>(),
        per_ip: None,
        direct_flights: 0.into(),
        bind: SocketAddr::from(([127, 0, 0, 1], 0)),
        backlog: Backlog::fixed::<16>(),
        stream: Default::default(),
        transport: Default::default(),
        egress: Default::default(),
    };
    let pending = (cfg.connections().nonzero().get() - 1)
        .min(<Backend as Source>::MAX_IN_FLIGHT.get())
        .min(schedule::LIMIT);
    let driver = try_config(cfg.connections()).expect("retained-credit listener settings");
    let mut finish = Completion::new();
    let accepted = LocalGate::new();
    let retained = LocalGate::new();
    let retained = retained.handle();
    let mut reports = Reports::<_>::new(driver, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    dope_test::scope::Driver::new(driver).run(
        (),
        dope_test::scope::Run::new(|_, mut session| {
            let hash = dope_runtime::random::HashState::new(&session.driver(), Domain::DEFAULT);
            {
                let install =
                    listener::Install::<KeyTag<0>, Bundle<Tcp, Teardown, Throughput>, _>::new(
                        cfg,
                        domain::Local::new(Teardown),
                    );
                let app = App::<Teardown> {
                    held: Cell::new([None, None]),
                    accepted: accepted.handle(),
                    observed: retained,
                };
                let watch = listener::Watch::new();
                let prepared = install
                    .prepare::<_, _, _>(hash, &mut session.driver())
                    .expect("install retained-credit listener");
                let listener = prepared
                    .build(app, &watch, &mut session.driver())
                    .expect("install retained-credit listener");

                let peer = Peer::at(listener.local_addr())
                    .try_connect()
                    .expect("connect retained-credit peer");
                peer.write_wait(Some(GUARD)).expect("peer write timeout");
                peer.write_all(b"held receive credit")
                    .expect("write retained-credit request");
                let result = session.with_quiesce(
                    &mut finish,
                    Host::new(listener),
                    Duration::ZERO,
                    |mut app| {
                        reached(
                            fibers::TEST.try_wait(&mut app, &retained, 1),
                            retained.hits(),
                            1,
                        );
                        Ok::<(), drive::Error>(())
                    },
                );
                let failure = result
                    .expect_err("zero-duration quiescence must time out after forced cleanup");
                assert!(
                    matches!(
                        &failure,
                        session::Error::Quiesce {
                            output: Ok(()),
                            drive: drive::Error::QuiescenceTimeout,
                            disarm: None,
                        }
                    ),
                    "quiescence must preserve completed shutdown and its timeout: {failure:?}"
                );
                session
                    .with_quiesce(&mut finish, Empty {}, Duration::from_secs(2), |_| {})
                    .expect("drain retained-credit executor");
                drop(peer);
            }
        }),
        |event| reports.push(event),
        crate::common::scenario::case::checked,
    );
    let mut accepts = 0;
    for report in reports.into_events().expect("reclaimed events") {
        let error = match report {
            Reclaimed::Accept {
                result: Err(Failure::Syscall(error)),
                flow: Flow::Last,
                ..
            } => {
                accepts += 1;
                error
            }
            Reclaimed::Recv {
                result: Err(error),
                flow: Flow::Last,
                ..
            } => error,
            _ => panic!("unexpected forced retirement: {report:?}"),
        };
        assert!(
            error.is_canceled(),
            "unexpected forced retirement: {error:?}"
        );
    }
    assert_eq!(accepts, pending, "each pending accept retires once");
}

#[test]
fn shutdown_scans_capacity() {
    let scenario_listener = Listener::new::<4096>(Default::default());
    let (scenario_application, scenario_wire) = (
        Drain {
            payload: Vec::new(),
            gate: Gate::new(),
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
            |case| assert!(case.addr().ip().is_loopback()),
        )
    }),
);
}

#[test]
fn reply_drains_first() {
    let want = Pattern(12_000).bytes();
    let gate = Gate::new();
    let scenario_listener = Listener::new::<64>(Default::default());
    let (scenario_application, scenario_wire) = (
        Drain {
            payload: want.clone(),
            gate: gate.clone(),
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
        Peer::at(case.addr())
            .exchange(b"GET\n".to_vec(), |peer| {
                reached(case.try_wait(&gate, 1), gate.hits(), 1);
                let got = peer
                    .finish()
                    .expect("finish client peer")
                    .expect("client peer failed");

                assert_eq!(got, want, "reply truncated or corrupted on the drain path");
                assert_eq!(gate.hits(), 1, "connection must close exactly once");
            })
            .expect("peer spawn failed");
    },
        )
    }),
);
}

#[test]
fn control_closes_idle() {
    let config = One::driver().expect("settings");
    let mut reports = Reports::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    dope_test::scope::Driver::new(config).run(
        (),
        dope_test::scope::Run::new(|_, mut session| {
            let mut finish = Completion::new();
            let closed = Gate::new();
            let id = Rc::new(Cell::new(None));
            let hash =
                dope_runtime::random::HashState::new(&session.driver(), listener::Domain::DEFAULT);
            {
                let install =
                    listener::Install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>::new(
                        One::config(),
                        domain::Local::new(Identity),
                    );
                let app = host::App {
                    id: Rc::clone(&id),
                    accepted: Gate::new(),
                    received: Gate::new(),
                    closed: closed.clone(),
                };
                let watch = listener::Watch::new();
                let prepared = install
                    .prepare::<_, _, _>(hash, &mut session.driver())
                    .expect("install listener");
                let listener = prepared
                    .build(app, &watch, &mut session.driver())
                    .expect("install listener");

                let addr = listener.local_addr();
                session
                    .with_quiesce(
                        &mut finish,
                        host::Host {
                            listener,
                            id,
                            checked: None,
                        },
                        Duration::from_secs(2),
                        |mut app| {
                            let peer = Peer::at(addr).try_connect().expect("connect");
                            reached(
                                fibers::TEST.try_wait(&mut app, &closed, 1),
                                closed.hits(),
                                1,
                            );
                            drop(peer);
                        },
                    )
                    .expect("close idle peer");
            }
        }),
        |event| reports.push(event),
        crate::common::scenario::case::checked,
    );
    assert!(
        reports.events().expect("reclaimed events").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn reinstalls_reject_stale_id() {
    let config = One::driver().expect("settings");
    let mut reports = Reports::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    dope_test::scope::Driver::new(config).run(
        (),
        dope_test::scope::Run::new(|_, mut session| {
            let mut finish = Completion::new();
            let mut previous = None;
            for _ in 0..2 {
                let accepted = Gate::new();
                let received = Gate::new();
                let closed = Gate::new();
                let observed = Rc::new(Cell::new(None));
                let requested = Rc::new(Cell::new(None));
                let matched = Rc::new(Cell::new(false));
                let checked = Gate::new();
                let hash = dope_runtime::random::HashState::new(
                    &session.driver(),
                    listener::Domain::DEFAULT,
                );
                {
                    let install =
                        listener::Install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>::new(
                            One::config(),
                            domain::Local::new(Identity),
                        );
                    let app = host::App {
                        id: Rc::clone(&observed),
                        accepted: accepted.clone(),
                        received: received.clone(),
                        closed: closed.clone(),
                    };
                    let watch = listener::Watch::new();
                    let prepared = install
                        .prepare::<_, _, _>(hash, &mut session.driver())
                        .expect("install same route");
                    let listener = prepared
                        .build(app, &watch, &mut session.driver())
                        .expect("install same route");

                    let addr = listener.local_addr();
                    session
                        .with_quiesce(
                            &mut finish,
                            host::Host {
                                listener,
                                id: Rc::clone(&requested),
                                checked: Some((Rc::clone(&matched), checked.clone())),
                            },
                            Duration::from_secs(2),
                            |mut app| {
                                let peer = Peer::at(addr).try_connect().expect("connect");
                                assert_eq!(
                                    fibers::TEST
                                        .try_wait(&mut app, &accepted, 1)
                                        .expect("accept"),
                                    Wait::Reached,
                                );
                                let current = observed.get().expect("accepted id");
                                if let Some(old) = previous {
                                    requested.set(Some(old));
                                    assert_eq!(
                                        fibers::TEST
                                            .try_wait(&mut app, &checked, 1)
                                            .expect("query old id"),
                                        Wait::Reached,
                                    );
                                    assert!(
                                        !matched.get(),
                                        "previous installation id accessed new connection"
                                    );
                                    peer.write_all(b"x").expect("write after stale close");
                                    assert_eq!(
                                        fibers::TEST
                                            .try_wait(&mut app, &received, 1)
                                            .expect("receive after stale close"),
                                        Wait::Reached,
                                    );
                                    assert_eq!(closed.hits(), 0, "old id closed new connection");
                                    requested.set(Some(current));
                                    assert_eq!(
                                        fibers::TEST
                                            .try_wait(&mut app, &closed, 1)
                                            .expect("close current id"),
                                        Wait::Reached,
                                    );
                                    assert!(matched.get(), "current id must select its connection");
                                } else {
                                    previous = Some(current);
                                }
                                Peer::try_reset(peer).expect("reset peer");
                            },
                        )
                        .expect("retire listener");
                };
            }
        }),
        |event| reports.push(event),
        crate::common::scenario::case::checked,
    );
    assert!(reports.events().expect("reclaimed events").is_empty());
}

#[test]
fn returned_buffers_resume_waiting_peer() {
    let cfg = config::Prepared::<Tcp> {
        connections: Capacity::fixed::<3>(),
        per_ip: None,
        direct_flights: 0.into(),
        bind: SocketAddr::from(([127, 0, 0, 1], 0)),
        backlog: Backlog::fixed::<16>(),
        stream: Default::default(),
        transport: Default::default(),
        egress: Default::default(),
    };
    let driver = try_config(cfg.connections())
        .expect("listener settings")
        .with_receive(dope_core::driver::settings::Receive::fixed::<2, 4096>());
    let accepted = LocalGate::new();
    let received = LocalGate::new();
    let accepted = accepted.handle();
    let received = received.handle();
    let mut finish = Completion::new();
    dope_test::scope::Driver::new(driver).run(
        (),
        dope_test::scope::Run::new(|_, mut session| {
            let hash = dope_runtime::random::HashState::new(&session.driver(), Domain::DEFAULT);
            let install = listener::Install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>::new(
                cfg,
                domain::Local::new(Identity),
            );
            let watch = listener::Watch::new();
            let prepared = install
                .prepare::<_, _, _>(hash, &mut session.driver())
                .expect("prepare listener");
            let listener = prepared
                .build(
                    App::<Identity> {
                        held: Cell::new([None, None]),
                        accepted,
                        observed: received,
                    },
                    &watch,
                    &mut session.driver(),
                )
                .expect("build listener");
            let address = listener.local_addr();
            session
                .with_quiesce(&mut finish, Host::new(listener), GUARD, |mut app| {
                    let holder = Peer::at(address).try_connect().expect("holding peer");
                    for count in 1..=2 {
                        holder.write_all(b"H").expect("hold native buffer");
                        reached(
                            fibers::TEST.try_wait(&mut app, &received, count),
                            received.hits(),
                            count,
                        );
                    }
                    let idle = Peer::at(address).try_connect().expect("idle peer");
                    reached(
                        fibers::TEST.try_wait(&mut app, &accepted, 2),
                        accepted.hits(),
                        2,
                    );
                    let waiting = Peer::at(address).try_connect().expect("waiting peer");
                    waiting.write_all(b"N").expect("input with both buffers held");
                    reached(
                        fibers::TEST.try_wait(&mut app, &accepted, 3),
                        accepted.hits(),
                        3,
                    );
                    assert_eq!(received.hits(), 2);
                    {
                        let listener = app.inspect();
                        assert_eq!(listener.len().get(), 3);
                        let held = &listener.handler().held;
                        let [first, second] = held.take();
                        assert_eq!(first.as_ref().map(|bytes| bytes.as_ref()), Some(&b"H"[..]));
                        assert_eq!(second.as_ref().map(|bytes| bytes.as_ref()), Some(&b"H"[..]));
                        held.set([None, second]);
                        drop(first);
                    }
                    reached(
                        fibers::TEST.try_wait(&mut app, &received, 3),
                        received.hits(),
                        3,
                    );
                    {
                        let listener = app.inspect();
                        assert_eq!(listener.len().get(), 3);
                        let [first, second] = listener.handler().held.take();
                        assert_eq!(first.as_ref().map(|bytes| bytes.as_ref()), Some(&b"N"[..]));
                        assert_eq!(second.as_ref().map(|bytes| bytes.as_ref()), Some(&b"H"[..]));
                    }
                    drop((holder, idle, waiting));
                })
                .expect("retire every native receive");
        }),
        |_| {},
        crate::common::scenario::case::checked,
    );
}
