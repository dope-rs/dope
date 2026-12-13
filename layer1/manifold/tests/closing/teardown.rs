use dope_test::harness::Executor;
use dope_test::turn::Reach as _;
use {
    crate::common::{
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
            socket::{
                accept::{Batch as _, Source},
                option::Source as _,
            },
        },
        driver::{
            route::{FrameworkTag, KeyTag, Tag, kind, table::conn::Capacity},
            schedule,
            settings::{Receive, claim::Needs},
        },
        executor::{
            drive,
            session::{self, PROPAGATE},
        },
        io::{
            event::net::accept::Failure,
            socket::{Backlog, option},
        },
    },
    dope_manifold::{
        app::{
            env::{Bundle, quota::Standard},
            receive::{Borrowed, Delivery},
        },
        network::{
            listener::{
                self, Domain, config, handler, native,
                topology::{Install, Layout},
            },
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

#[test]
fn forced_releases_owner() {
    forced_owner::<native::Fixed>();
    if Backend::batch().is_some() {
        forced_owner::<native::Ordinary>();
    }
}

fn forced_owner<N: native::Listen<Tcp>>() {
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
    let driver = Needs::from_tree(
        &Layout::<KeyTag<0>, Delivery<Borrowed, false, false>, N>::new(cfg.connections()),
    )
    .and_then(|needs| needs.resolve::<Throughput>())
    .expect("listener settings");
    let admitted = Gate::new();
    let released = Gate::new();
    let returned = Gate::new();
    let events = Rc::new(Trace::new());
    let mut reports = Reports::new(driver, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    Executor((), driver)
        .try_run(&mut reports, |session, domains, seed| {
            let hash = random::HashState::new(session.driver(), Domain::DEFAULT);
            {
                let install = Install::<
                    KeyTag<0>,
                    Bundle<Tcp, Identity, Throughput, Throughput, Standard, N>,
                    _,
                >::new(cfg, Identity);
                let app = egress::App::<N> {
                    _native: Default::default(),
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
                    .prepare::<_, _, _>(hash, session.driver(), crate::common::route(seed))
                    .expect("install listener");
                let listener = prepared
                    .build(app, &watch, session.driver(), domains)
                    .expect("install listener");

                let peer = Peer::at(listener.local_addr())
                    .try_connect()
                    .expect("connect peer");
                peer.write_all(b"request").expect("write request");
                let result = PROPAGATE.run(session, listener, Duration::ZERO, |app| {
                    app.reach(&admitted, 1);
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
                if N::ORDINARY {
                    peer.read_wait(Some(GUARD)).expect("close timeout");
                    let received = Peer::try_read_all(&peer).expect("socket reached EOF");
                    assert!(QUEUED_BODY.starts_with(&received));
                    assert!(!received.is_empty() && received.len() < QUEUED_BODY.len());
                }
                drop(peer);
            };
        })
        .expect("native lifecycle");
    assert!(
        reports
            .events()
            .expect("reclaimed events")
            .iter()
            .all(|report| match report {
                Reclaimed::Send { result: Ok(_), .. } => true,
                Reclaimed::Poll {
                    result: Err(error), ..
                } => N::ORDINARY && error.is_canceled(),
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
    Executor((), driver)
        .try_run(&mut reports, |session, domains, seed| {
            let hash = random::HashState::new(session.driver(), Domain::DEFAULT);
            {
                let install =
                    Install::<KeyTag<0>, Bundle<Tcp, Teardown, Throughput>, _>::new(cfg, Teardown);
                let app = App::<Teardown> {
                    held: Cell::new([None, None]),
                    accepted: accepted.handle(),
                    observed: retained,
                };
                let watch = listener::Watch::new();
                let prepared = install
                    .prepare::<_, _, _>(hash, session.driver(), crate::common::route(seed))
                    .expect("install retained-credit listener");
                let listener = prepared
                    .build(app, &watch, session.driver(), domains)
                    .expect("install retained-credit listener");

                let peer = Peer::at(listener.local_addr())
                    .try_connect()
                    .expect("connect retained-credit peer");
                peer.write_wait(Some(GUARD)).expect("peer write timeout");
                peer.write_all(b"held receive credit")
                    .expect("write retained-credit request");
                let result = PROPAGATE.run(session, listener, Duration::ZERO, |app| {
                    app.reach(&retained, 1);
                    Ok::<(), drive::Error>(())
                });
                assert!(
                    matches!(
                        result,
                        Err(session::Error::Quiesce {
                            output: Ok(()),
                            drive: drive::Error::QuiescenceTimeout,
                            disarm: None,
                        })
                    ),
                    "quiescence must preserve completed shutdown and its timeout: {result:?}"
                );
                PROPAGATE
                    .run(session, Empty {}, Duration::from_secs(2), |_| {})
                    .expect("drain retained-credit executor");
                drop(peer);
            }
        })
        .expect("native lifecycle");
    let mut accepts = 0;
    for report in reports.into_events().expect("reclaimed events") {
        if matches!(
            report,
            Reclaimed::Accept {
                result: Err(Failure::Syscall(Errno::CANCELED)),
                flow: Flow::Last,
                ..
            }
        ) {
            accepts += 1;
        } else {
            assert!(
                matches!(
                    report,
                    Reclaimed::Recv {
                        result: Err(Errno::CANCELED),
                        flow: Flow::Last,
                        ..
                    }
                ),
                "unexpected forced retirement: {report:?}"
            );
        }
    }
    assert_eq!(accepts, pending, "each pending accept retires once");
}

#[test]
fn shutdown_scans_capacity() {
    let setup = Listener::new::<4096>(Default::default());
    setup
        .run::<Bundle<Tcp, Identity, Throughput>, _, _, _>(
            Drain {
                payload: &[],
                gate: Gate::new(),
            },
            Identity,
            |case| assert!(case.inspect().local_addr().ip().is_loopback()),
        )
        .expect("listener lifecycle");
}

#[test]
fn reply_drains_first() {
    let want = Pattern(12_000).bytes();
    let gate = Gate::new();
    let setup = Listener::new::<64>(Default::default());
    setup
        .run::<Bundle<Tcp, Identity, Throughput>, _, _, _>(
            Drain {
                payload: &want,
                gate: gate.clone(),
            },
            Identity,
            |case| {
                Peer::at(case.inspect().local_addr())
                    .exchange(b"GET\n".to_vec(), |peer| {
                        case.reach(&gate, 1);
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
        .expect("listener lifecycle");
}

#[test]
fn control_closes_idle() {
    for reuse in [false, true] {
        let config = One::driver().expect("settings");
        Executor::audit(
            config,
            [<FrameworkTag<kind::Any> as Tag>::ROUTE],
            |session, domains, seed| {
                let accepted = Gate::new();
                let received = Gate::new();
                let closed = Gate::new();
                let observed = Rc::new(Cell::new(None));
                let wanted = if reuse {
                    Rc::default()
                } else {
                    Rc::clone(&observed)
                };
                let check = reuse.then(|| (Rc::new(Cell::new(false)), Gate::new()));
                let hash = random::HashState::new(session.driver(), listener::Domain::DEFAULT);
                {
                    let install = Install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>::new(
                        One::config(),
                        Identity,
                    );
                    let app = host::App {
                        id: Rc::clone(&observed),
                        accepted: accepted.clone(),
                        received: received.clone(),
                        closed: closed.clone(),
                    };
                    let watch = listener::Watch::new();
                    let prepared = install
                        .prepare::<_, _, _>(hash, session.driver(), crate::common::route(seed))
                        .expect("prepare listener");
                    let listener = prepared
                        .build(app, &watch, session.driver(), domains)
                        .expect("install listener");

                    let addr = listener.local_addr();
                    PROPAGATE
                        .run(
                            session,
                            host::Host {
                                listener,
                                id: Rc::clone(&wanted),
                                checked: check.clone(),
                            },
                            Duration::from_secs(2),
                            |app| {
                                let peer = Peer::at(addr).try_connect().expect("connect");
                                let Some((matched, checked)) = check else {
                                    app.reach(&closed, 1);
                                    drop(peer);
                                    return;
                                };
                                app.reach(&accepted, 1);
                                let old = observed.get().expect("first id");
                                Backend::reset::<Error>(peer).expect("reset peer");
                                app.reach(&closed, 1);
                                let peer = Peer::at(addr).try_connect().expect("reconnect");
                                app.reach(&accepted, 2);
                                let current = observed.get().expect("second id");
                                assert_eq!(old.index(), current.index());
                                wanted.set(Some(old));
                                app.reach(&checked, 1);
                                assert!(!matched.get(), "stale id accessed new connection");
                                peer.write_all(b"x").expect("write after stale close");
                                app.reach(&received, 1);
                                assert_eq!(closed.hits(), 1, "old id closed new connection");
                                wanted.set(Some(current));
                                app.reach(&closed, 2);
                                assert!(matched.get(), "current id must select its connection");
                                Backend::reset::<Error>(peer).expect("reset peer");
                            },
                        )
                        .expect("retire listener");
                };
                if reuse {
                    assert_eq!(closed.hits(), 2);
                }
            },
        );
    }
}

#[test]
fn buffers_resume_peer() {
    use o3::buffer::{
        Residency as _, View,
        hold::{self, raw::Retain},
        resident,
        storage::{Shared, provided::raw::Paid},
    };
    use o3::mem::slot;
    use std::mem::MaybeUninit;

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
    Executor((), driver)
        .try_run(
            &mut reports,
            |session, domains: &mut (resident::Domain, ()), seed| {
                let (payer, routes) = seed.split();
                let budget = domains.0.try_budget(1, payer).expect("one copied byte");
                let hash = random::HashState::new(session.driver(), Domain::DEFAULT);
                let install =
                    Install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>::new(cfg, Identity);
                let watch = listener::Watch::new();
                let prepared = install
                    .prepare::<_, _, _>(hash, session.driver(), routes.split().1.rank::<0>())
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
                        &mut domains.1,
                    )
                    .expect("build listener");
                let address = listener.local_addr();
                PROPAGATE
                    .run(session, listener, GUARD, |app| {
                        let holder = Peer::at(address).try_connect().expect("holding peer");
                        for count in 1..=2 {
                            holder.write_all(b"H").expect("hold native buffer");
                            app.reach(&received, count);
                        }
                        let idle = Peer::at(address).try_connect().expect("idle peer");
                        app.reach(&accepted, 2);
                        let waiting = Peer::at(address).try_connect().expect("waiting peer");
                        waiting
                            .write_all(b"N")
                            .expect("input with both buffers held");
                        app.reach(&accepted, 3);
                        assert_eq!(received.hits(), 2);
                        let copy = {
                            let listener = app.inspect();
                            assert_eq!(listener.len().get(), 3);
                            let held = &listener.handler().held;
                            let [first, second] = held.take();
                            assert_eq!(first.as_ref().map(|bytes| bytes.as_ref()), Some(&b"H"[..]));
                            assert_eq!(
                                second.as_ref().map(|bytes| bytes.as_ref()),
                                Some(&b"H"[..])
                            );
                            held.set([None, second]);
                            let chunk =
                                first.expect("first buffer").bill::<Paid<_>>().into_source();
                            assert!(chunk.resident() > chunk.as_ref().len());
                            let mut place = MaybeUninit::<Shared<hold::Owner<'_>>>::uninit();
                            Retain::try_copy(
                                View::new(&chunk),
                                budget,
                                slot::Vacant::new(&mut place),
                            )
                            .expect("copy first native byte")
                            .into_inner()
                        };
                        app.reach(&received, 3);
                        assert_eq!(copy.as_ref(), b"H");
                        drop(copy);
                        {
                            let listener = app.inspect();
                            assert_eq!(listener.len().get(), 3);
                            let [first, second] = listener.handler().held.take();
                            assert_eq!(first.as_ref().map(|bytes| bytes.as_ref()), Some(&b"N"[..]));
                            assert_eq!(
                                second.as_ref().map(|bytes| bytes.as_ref()),
                                Some(&b"H"[..])
                            );
                        }
                        drop((holder, idle, waiting));
                    })
                    .expect("retire every native receive");
            },
        )
        .expect("native lifecycle");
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
