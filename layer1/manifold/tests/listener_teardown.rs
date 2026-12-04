use {
    common::{
        manifold::{
            Pattern,
            listener::{
                coupled::QUEUED_BODY,
                egress::{self, Event},
                finish::{
                    Drain,
                    close::host,
                    teardown::{App, Teardown},
                },
                trace::One,
            },
        },
        scenario::{app::Empty, case::Listener},
    },
    dope_core::{
        Backend, Errno,
        dope_sys::io::{
            reactor::{complete::flags::Flow, event::Reclaimed},
            socket::{accept::Source, option::Source as _},
        },
        driver::{
            route::{FrameworkTag, KeyTag, Tag, kind, table::conn::Capacity},
            schedule,
            settings::Receive,
        },
        executor::{
            Build as _, drive,
            session::{self, Session},
        },
        io::{
            event::net::accept::Failure,
            socket::{Backlog, option},
        },
    },
    dope_manifold::{
        app::env::Bundle,
        network::{
            listener::{self, Domain, config, handler},
            wire::Identity,
        },
        timing::Throughput,
    },
    dope_net::{
        link::egress::{Config, Credit},
        tcp::{self, Tcp},
    },
    dope_runtime::random,
    dope_test::{
        fibers,
        harness::{
            GUARD,
            observe::Trace,
            peer::{Error, Peer},
            signals::{Gate, LocalGate, Progress as _},
        },
        reclaim::Reports,
    },
    std::{cell::Cell, net::SocketAddr, rc::Rc, time::Duration},
};

pub mod common;

#[test]
fn forced_releases_owner() {
    let cfg = config::Prepared::<Tcp> {
        connections: Capacity::fixed::<4>(),
        per_ip: None,
        direct_flights: 1.into(),
        bind: SocketAddr::from(([127, 0, 0, 1], 0)),
        backlog: Backlog::fixed::<16>(),
        stream: tcp::StreamConfig {
            send_buffer_size: Some(option::Buffer::try_from(1024_usize).expect("socket buffer")),
            ..Default::default()
        },
        transport: Default::default(),
        egress: Config::shared(Credit::fixed::<0, 0>()),
    };
    let driver = Teardown::try_config(cfg.connections()).expect("listener settings");
    let admitted = Gate::new();
    let released = Gate::new();
    let returned = Gate::new();
    let events = Rc::new(Trace::new());
    let mut reports = Reports::new(driver, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    ().run(
        driver,
        (),
        (),
        &mut reports,
        |(), _, session| {
            let hash = random::HashState::new(session.driver(), Domain::DEFAULT);
            {
                let install =
                    listener::Install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>::new(
                        cfg, Identity,
                    );
                let app = egress::App {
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
                    .prepare::<_, _, _>(hash, session.driver())
                    .expect("install listener");
                let listener = prepared
                    .build(app, &watch, session.driver())
                    .expect("install listener");

                let peer = Peer::at(listener.local_addr())
                    .try_connect()
                    .expect("connect peer");
                peer.write_all(b"request").expect("write request");
                let result = Session::run_for(session, listener, Duration::ZERO, |app| {
                    fibers::TEST
                        .try_wait(app, &admitted, 1)
                        .expect("drive progress");
                    assert_eq!((returned.hits(), released.hits()), (0, 0));
                });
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
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(
        reports
            .events()
            .expect("reclaimed events")
            .iter()
            .all(|report| match report {
                Reclaimed::Send { result: Ok(_), .. } => true,
                Reclaimed::Send {
                    result: Err(error), ..
                }
                | Reclaimed::Recv {
                    result: Err(error),
                    flow: Flow::Last,
                    ..
                }
                | Reclaimed::Accept {
                    result: Err(Failure::Syscall(error)),
                    flow: Flow::Last,
                    ..
                } => error.is_canceled(),
                _ => false,
            }),
        "unexpected forced retirement: {reports:?}"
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
    let driver =
        Teardown::try_config(cfg.connections()).expect("retained-credit listener settings");
    let accepted = LocalGate::new();
    let retained = LocalGate::new();
    let retained = retained.handle();
    let mut reports = Reports::<_>::new(driver, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    ().run(
        driver,
        (),
        (),
        &mut reports,
        |(), _, session| {
            let hash = random::HashState::new(session.driver(), Domain::DEFAULT);
            {
                let install =
                    listener::Install::<KeyTag<0>, Bundle<Tcp, Teardown, Throughput>, _>::new(
                        cfg, Teardown,
                    );
                let app = App::<Teardown> {
                    held: Cell::new([None, None]),
                    accepted: accepted.handle(),
                    observed: retained,
                };
                let watch = listener::Watch::new();
                let prepared = install
                    .prepare::<_, _, _>(hash, session.driver())
                    .expect("install retained-credit listener");
                let listener = prepared
                    .build(app, &watch, session.driver())
                    .expect("install retained-credit listener");

                let peer = Peer::at(listener.local_addr())
                    .try_connect()
                    .expect("connect retained-credit peer");
                peer.write_wait(Some(GUARD)).expect("peer write timeout");
                peer.write_all(b"held receive credit")
                    .expect("write retained-credit request");
                let result = Session::run_for(session, listener, Duration::ZERO, |app| {
                    fibers::TEST
                        .try_wait(app, &retained, 1)
                        .expect("drive progress");
                    Ok::<(), drive::Error>(())
                });
                let failure = result
                    .err()
                    .expect("zero-duration quiescence must time out after forced cleanup");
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
                Session::run_for(session, Empty {}, Duration::from_secs(2), |_| {})
                    .expect("drain retained-credit executor");
                drop(peer);
            }
        },
        |native| native.expect("native lifecycle"),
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
    let setup = Listener::new::<4096>(Default::default());
    let (logic, wiring) = (
        Drain {
            payload: Vec::new(),
            gate: Gate::new(),
        },
        Identity,
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Identity, Throughput>, _, _>(
                logic,
                wiring,
                |case| assert!(case.inspect().local_addr().ip().is_loopback()),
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
fn reply_drains_first() {
    let want = Pattern(12_000).bytes();
    let gate = Gate::new();
    let setup = Listener::new::<64>(Default::default());
    let (logic, wiring) = (
        Drain {
            payload: want.clone(),
            gate: gate.clone(),
        },
        Identity,
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Identity, Throughput>, _, _>(
                logic,
                wiring,
                |case| {
                    Peer::at(case.inspect().local_addr())
                        .exchange(b"GET\n".to_vec(), |peer| {
                            fibers::TEST
                                .try_wait(case, &gate, 1)
                                .expect("drive progress");
                            let got = peer
                                .finish()
                                .expect("finish client peer")
                                .expect("client peer failed");

                            assert_eq!(got, want, "reply truncated or corrupted on the drain path");
                            assert_eq!(gate.hits(), 1, "connection must close exactly once");
                        })
                        .expect("peer spawn failed");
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
fn control_closes_idle() {
    let config = One::driver().expect("settings");
    let mut reports = Reports::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    ().run(
        config,
        (),
        (),
        &mut reports,
        |(), _, session| {
            let closed = Gate::new();
            let id = Rc::new(Cell::new(None));
            let hash = random::HashState::new(session.driver(), listener::Domain::DEFAULT);
            {
                let install =
                    listener::Install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>::new(
                        One::config(),
                        Identity,
                    );
                let app = host::App {
                    id: Rc::clone(&id),
                    accepted: Gate::new(),
                    received: Gate::new(),
                    closed: closed.clone(),
                };
                let watch = listener::Watch::new();
                let prepared = install
                    .prepare::<_, _, _>(hash, session.driver())
                    .expect("install listener");
                let listener = prepared
                    .build(app, &watch, session.driver())
                    .expect("install listener");

                let addr = listener.local_addr();
                Session::run_for(
                    session,
                    host::Host {
                        listener,
                        id,
                        checked: None,
                    },
                    Duration::from_secs(2),
                    |app| {
                        let peer = Peer::at(addr).try_connect().expect("connect");
                        fibers::TEST
                            .try_wait(app, &closed, 1)
                            .expect("drive progress");
                        drop(peer);
                    },
                )
                .expect("close idle peer");
            }
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(
        reports.events().expect("reclaimed events").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn reinstall_rejects_stale() {
    let config = One::driver().expect("settings");
    let mut reports = Reports::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    ().run(
        config,
        (),
        (),
        &mut reports,
        |(), _, session| {
            let mut previous = None;
            for _ in 0..2 {
                let accepted = Gate::new();
                let received = Gate::new();
                let closed = Gate::new();
                let observed = Rc::new(Cell::new(None));
                let wanted = Rc::new(Cell::new(None));
                let matched = Rc::new(Cell::new(false));
                let checked = Gate::new();
                let hash = random::HashState::new(session.driver(), listener::Domain::DEFAULT);
                {
                    let install = listener::Install::<
                        KeyTag<0>,
                        Bundle<Tcp, Identity, Throughput>,
                        _,
                    >::new(One::config(), Identity);
                    let app = host::App {
                        id: Rc::clone(&observed),
                        accepted: accepted.clone(),
                        received: received.clone(),
                        closed: closed.clone(),
                    };
                    let watch = listener::Watch::new();
                    let prepared = install
                        .prepare::<_, _, _>(hash, session.driver())
                        .expect("install same route");
                    let listener = prepared
                        .build(app, &watch, session.driver())
                        .expect("install same route");

                    let addr = listener.local_addr();
                    Session::run_for(
                        session,
                        host::Host {
                            listener,
                            id: Rc::clone(&wanted),
                            checked: Some((Rc::clone(&matched), checked.clone())),
                        },
                        Duration::from_secs(2),
                        |app| {
                            let peer = Peer::at(addr).try_connect().expect("connect");
                            fibers::TEST.try_wait(app, &accepted, 1).expect("accept");
                            let current = observed.get().expect("accepted id");
                            if let Some(old) = previous {
                                wanted.set(Some(old));
                                fibers::TEST
                                    .try_wait(app, &checked, 1)
                                    .expect("query old id");
                                assert!(
                                    !matched.get(),
                                    "previous installation id accessed new connection"
                                );
                                peer.write_all(b"x").expect("write after stale close");
                                fibers::TEST
                                    .try_wait(app, &received, 1)
                                    .expect("receive after stale close");
                                assert_eq!(closed.hits(), 0, "old id closed new connection");
                                wanted.set(Some(current));
                                fibers::TEST
                                    .try_wait(app, &closed, 1)
                                    .expect("close current id");
                                assert!(matched.get(), "current id must select its connection");
                            } else {
                                previous = Some(current);
                            }
                            Backend::reset::<Error>(peer).expect("reset peer");
                        },
                    )
                    .expect("retire listener");
                };
            }
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(reports.events().expect("reclaimed events").is_empty());
}

#[test]
fn buffers_resume_peer() {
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
    let driver = Teardown::try_config(cfg.connections())
        .expect("listener settings")
        .with_receive(Receive::fixed::<2, 4096>());
    let accepted = LocalGate::new();
    let received = LocalGate::new();
    let accepted = accepted.handle();
    let received = received.handle();
    let mut reports = Reports::new(driver, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    ().run(
        driver,
        (),
        (),
        &mut reports,
        |(), _, session| {
            let hash = random::HashState::new(session.driver(), Domain::DEFAULT);
            let install = listener::Install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>::new(
                cfg, Identity,
            );
            let watch = listener::Watch::new();
            let prepared = install
                .prepare::<_, _, _>(hash, session.driver())
                .expect("prepare listener");
            let listener = prepared
                .build(
                    App::<Identity> {
                        held: Cell::new([None, None]),
                        accepted,
                        observed: received,
                    },
                    &watch,
                    session.driver(),
                )
                .expect("build listener");
            let address = listener.local_addr();
            Session::run_for(session, listener, GUARD, |app| {
                let holder = Peer::at(address).try_connect().expect("holding peer");
                for count in 1..=2 {
                    holder.write_all(b"H").expect("hold native buffer");
                    fibers::TEST
                        .try_wait(app, &received, count)
                        .expect("drive progress");
                }
                let idle = Peer::at(address).try_connect().expect("idle peer");
                fibers::TEST
                    .try_wait(app, &accepted, 2)
                    .expect("drive progress");
                let waiting = Peer::at(address).try_connect().expect("waiting peer");
                waiting
                    .write_all(b"N")
                    .expect("input with both buffers held");
                fibers::TEST
                    .try_wait(app, &accepted, 3)
                    .expect("drive progress");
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
                fibers::TEST
                    .try_wait(app, &received, 3)
                    .expect("drive progress");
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
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(
        reports
            .events()
            .expect("reclaimed events")
            .iter()
            .all(|event| {
                matches!(event, Reclaimed::RecvRoute {
                result: Err(error),
                flow: Flow::Last,
                ..
            } if *error == Errno::NO_BUFFER_SPACE)
            }),
        "unexpected reclaimed operations: {reports:?}"
    );
}
