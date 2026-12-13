use dope_core::executor::root::Runner as _;
use dope_test::harness::Executor;
use dope_test::turn::Reach as _;
use {
    crate::common::{
        manifold::listener::trace::{self, App, Connect as _, One},
        scenario::case::{Failure, Listener},
    },
    dope_core::{
        Backend,
        dope_sys::io::{
            reactor::{complete::flags::Flow, event::Reclaimed},
            socket::option::Source as _,
        },
        driver::{
            route::{FrameworkTag, KeyTag, Tag, kind, table::conn::Capacity},
            settings::{Resource as _, claim::Needs},
        },
        executor::session::{self, PROPAGATE},
        io::{event::net::accept, socket::Backlog},
    },
    dope_manifold::{
        app::{
            creation,
            env::{Bundle, quota::PerIp},
            receive::{Borrowed, Delivery},
        },
        network::{
            listener::{
                self, config,
                topology::{Install, Layout},
            },
            wire::Identity,
        },
        timing::Throughput,
    },
    dope_net::tcp::Tcp,
    dope_runtime::random,
    dope_test::{
        harness::{
            peer::{Error, Peer},
            signals::{Gate, Progress as _},
        },
        reclaim::{Events, Reports},
    },
    std::{env::consts, rc::Rc, time::Duration},
};
#[test]
fn local_slots_reuse() {
    for (per_ip, burst) in [
        (PerIp::UNLIMITED, false),
        (PerIp::fixed::<1>(), false),
        (PerIp::fixed::<2>(), false),
        (PerIp::UNLIMITED, true),
    ] {
        let first = Rc::new(trace::Trace::default());
        let second = Rc::new(trace::Trace::default());
        let accepted = [Gate::new(), Gate::new()];
        let left =
            Layout::<KeyTag<0>, Delivery<Borrowed, false, false>>::new(Capacity::fixed::<1>());
        let right =
            Layout::<KeyTag<1>, Delivery<Borrowed, false, false>>::new(Capacity::fixed::<1>());
        let needs = left.include_in(Needs::new()).expect("first route");
        let settings = right
            .include_in(needs)
            .expect("second route")
            .resolve::<Throughput>()
            .expect("listener resources");
        let runtime = settings;
        let mut reports = Reports::<_>::new(settings, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        Executor((), runtime)
            .try_run(
                &mut reports,
                |session, (left, right): &mut ((), ()), seed| {
                    let (rest, key) = seed.split().1.split();
                    let mut config = One::config();
                    config.per_ip = Some(per_ip);
                    if burst {
                        config.backlog = Backlog::fixed::<4>();
                    }
                    let hash =
                        random::HashState::new(session.driver(), listener::Domain::for_listener(0));
                    let watch_a = listener::Watch::new();
                    let prepared = Install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>::new(
                        config, Identity,
                    )
                    .prepare::<_, _, _>(hash, session.driver(), key.rank::<0>())
                    .expect("first listener");
                    let left = prepared
                        .build(
                            App::<true> {
                                trace: first.clone(),
                                gate: accepted[0].clone(),
                            },
                            &watch_a,
                            session.driver(),
                            left,
                        )
                        .expect("bind prepared first listener");
                    let a = left.local_addr();
                    let hash =
                        random::HashState::new(session.driver(), listener::Domain::for_listener(1));
                    let mut config = One::config();
                    config.per_ip = Some(per_ip);
                    let app = App::<true> {
                        trace: second.clone(),
                        gate: accepted[1].clone(),
                    };
                    let watch_b = listener::Watch::new();
                    let prepared = Install::<KeyTag<1>, Bundle<Tcp, Identity, Throughput>, _>::new(
                        config, Identity,
                    )
                    .prepare::<_, _, _>(hash, session.driver(), rest.split().1.rank::<1>())
                    .expect("second listener");
                    let right = prepared
                        .build(app, &watch_b, session.driver(), right)
                        .expect("second listener");

                    let b = right.local_addr();
                    PROPAGATE
                        .run(
                            session,
                            trace::Pair {
                                first: left,
                                second: right,
                            },
                            Duration::from_secs(2),
                            |host| {
                                let held = Peer::at(a).try_connect().expect("first peer");
                                let extra = burst.then(|| a.connect_n(2).expect("burst peers"));
                                let waiting = burst.then(|| {
                                    Peer::at(b).try_connect().expect("queued second peer")
                                });
                                host.reach(&accepted[0], 1);
                                let peer = waiting.unwrap_or_else(|| {
                                    Peer::at(b).try_connect().expect("second peer")
                                });
                                if let Some(extra) = extra {
                                    for peer in extra {
                                        Backend::reset::<Error>(peer).expect("surplus reset");
                                    }
                                    Backend::reset::<Error>(peer).expect("second reset");
                                    drop(held);
                                    host.reach(&first.closed, 1);
                                    host.reach(&first.retired, accepted[0].hits());
                                    let want = accepted[1].hits();
                                    if want != 0 {
                                        host.reach(&second.closed, want);
                                        host.reach(&second.retired, want);
                                    }
                                    let peer = Peer::at(a).try_connect().expect("first recovery");
                                    peer.write_all(b"first").expect("first data");
                                    host.reach(&first.received, 1);
                                    let peer = Peer::at(b).try_connect().expect("second recovery");
                                    peer.write_all(b"second").expect("second data");
                                    host.reach(&second.received, 1);
                                    return;
                                }
                                host.reach(&accepted[1], 1);
                                assert_eq!(first.closed.hits(), 0);
                                drop(peer);
                                host.reach(&second.closed, 1);
                                let peer = Peer::at(b).try_connect().expect("reused peer");
                                host.reach(&accepted[1], 2);
                                assert_eq!(first.closed.hits(), 0);
                                drop(peer);
                                host.reach(&second.closed, 2);
                                drop(held);
                            },
                        )
                        .expect("both listeners retire");
                },
            )
            .expect("native lifecycle");
        if burst {
            assert_burst(&reports);
        } else {
            reports.assert_empty();
            assert_eq!((first.accepted.get(), second.accepted.get()), (1, 2));
            assert_eq!((first.closed.hits(), second.closed.hits()), (1, 2));
        }
    }
}

#[test]
fn control_keeps_failure() {
    use std::{
        net::{SocketAddr, TcpListener},
        ops::ControlFlow,
        os::fd::AsFd as _,
    };

    use crate::common::manifold::listener::Native;
    use dope_core::executor::drive;
    use dope_core::{
        Backend, Errno,
        dope_sys::io::socket::{How, Socket as _},
    };
    use dope_manifold::network::listener::{AcceptError, ExecutionError};
    use dope_test::harness::GUARD;

    let expected = AcceptError::Completion(accept::Failure::Syscall(Errno::INVALID_ARGUMENT));
    for (per_ip, retiring, timeout) in [
        (None, false, false),
        (None, true, false),
        (Some(PerIp::fixed::<1>()), true, false),
        (None, false, true),
    ] {
        let bind = SocketAddr::from(([127, 0, 0, 1], 0));
        let fault = TcpListener::bind(bind).expect("listener address");
        let addr = fault.local_addr().expect("bound address");
        assert_ne!(addr.port(), 0);
        let bound = fault.try_clone().expect("listener fault descriptor");
        let config = config::Prepared {
            connections: Capacity::fixed::<1>(),
            direct_flights: config::Flights::Minimum,
            bind,
            backlog: Backlog::fixed::<1>(),
            stream: Default::default(),
            per_ip,
            transport: Default::default(),
            egress: Default::default(),
        };
        let app = App::<true> {
            trace: Rc::new(trace::Trace::default()),
            gate: Gate::new(),
        };
        let runtime = Needs::from_tree(
            &Layout::<KeyTag<0>, Delivery<Borrowed, false, false>>::new(config.connections()),
        )
        .expect("listener resources")
        .resolve::<Throughput>()
        .expect("listener resources");
        let mut reports = Events::default();
        let result = Executor((), runtime)
            .try_run(&mut reports, |session, domains, seed| {
                let install = Install::<
                    KeyTag<0>,
                    Bundle<Native, Identity, Throughput>,
                    _,
                >::select(config, Identity, Some(Native::Tcp(bound)));
                let hash =
                    random::HashState::new(session.driver(), listener::Domain::for_listener(0));
                let mut watched = listener::Watch::new();
                let prepared = install.prepare::<_, _, _>(hash, session.driver(), crate::common::route(seed))?;
                let (watch, wait) = watched.split();
                let host = prepared.build(app, watch, session.driver(), domains)?;
                assert_eq!(host.local_addr(), addr);
                let shutdown = Backend::shutdown::<Errno>(fault.as_fd(), How::READ);
                if consts::OS == "macos" {
                    assert_eq!(
                        shutdown,
                        Err(Errno::try_from(libc::ENOTCONN).expect("not connected errno"))
                    );
                } else {
                    shutdown.expect("stop native listener");
                }

                if !retiring && !timeout && consts::OS != "macos" {
                    let done = session::OBSERVE.run(session, host, (), |app| app.drive_until((), wait));
                    let result = watch.finish(done);
                    assert!(matches!(
                        result,
                        Ok((Err(ExecutionError::Accept { cause, drive: None }), None)) if cause == expected,
                    ));
                    return Ok::<(), creation::Error>(());
                }
                let done = session::OBSERVE.run(
                    session,
                    host,
                    if timeout && consts::OS != "macos" {
                        Duration::ZERO
                    } else {
                        GUARD
                    },
                    |app| {
                        if consts::OS == "macos" {
                            assert_eq!(watch.error(), None);
                            return Ok(ControlFlow::Continue(()));
                        }
                        if retiring {
                            app.run_turns(GUARD, trace::Turns(0))
                                .expect("arm accept before shutdown");
                            assert_eq!(watch.error(), None);
                            Ok(ControlFlow::Continue(()))
                        } else {
                            assert_eq!(
                                app.run_turns(GUARD, wait).expect("terminal accept"),
                                expected
                            );
                            app.run_turns(Duration::ZERO, trace::Turns(0))
                                .map(ControlFlow::Continue)
                        }
                    },
                );
                match watch.finish(done) {
                    Ok((Err(ExecutionError::Accept { cause, drive: None }), None)) if !timeout => {
                        assert_eq!(cause, expected);
                    }
                    Ok((
                        Err(ExecutionError::Accept {
                            cause,
                            drive: Some(drive::Error::Timeout),
                        }),
                        Some(session::Shutdown {
                            drive: drive::Error::QuiescenceTimeout,
                            disarm: None,
                        }),
                    )) if timeout => assert_eq!(cause, expected),
                    Ok((Ok(()), None)) if consts::OS == "macos" => {}
                    result => panic!("listener outcome: {result:?}"),
                }
                Ok(())
            })
            .expect("native lifecycle");
        result.expect("listener");
    }
}

#[test]
fn burst_recovers() {
    let trace = Rc::new(trace::Trace::default());
    let gate = Gate::new();
    let setup = Listener::<Delivery<Borrowed, false, false>>::new::<1>(Default::default())
        .per_ip(PerIp::UNLIMITED);
    let app = App::<true> {
        trace: trace.clone(),
        gate: gate.clone(),
    };
    let settings = setup
        .settings::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
        .expect("listener layout");
    let mut reports = Reports::new(settings, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    Executor((), settings)
        .try_run(&mut reports, |session, domains, seed| {
            let watch = listener::Watch::new();
            let native = setup
                .try_build::<KeyTag<0>, _, Bundle<Tcp, Identity, Throughput>, _>(
                    app,
                    Identity,
                    &watch,
                    session.driver(),
                    crate::common::route(seed),
                    domains,
                )
                .map_err(Failure::Install)?;
            PROPAGATE
                .run(session, native, Duration::from_secs(2), |case| {
                    let peer = Peer::at(case.inspect().local_addr());
                    let held = peer.try_connect().expect("first peer");
                    let extra = peer.try_connect().expect("burst peer");
                    case.reach(&gate, 1);
                    Backend::reset::<Error>(extra).expect("surplus reset");
                    drop(held);
                    case.reach(&trace.closed, 1);
                    case.reach(&trace.retired, gate.hits());
                    assert_eq!(watch.error(), None);
                    assert_eq!(case.inspect().len().get(), 0);
                    let recovery = peer.try_connect().expect("recovery peer");
                    recovery.write_all(b"recovered").expect("recovery data");
                    case.reach(&trace.received, 1);
                })
                .map_err(Failure::Application)
        })
        .expect("native lifecycle")
        .expect("listener run");
    assert_burst(&reports);
}

fn assert_burst(reports: &Reports<1>) {
    let expected = if consts::OS == "macos" {
        accept::Failure::Capacity { close: Ok(()) }
    } else {
        accept::Failure::Syscall(dope_core::Errno::try_from(libc::ENFILE).expect("errno"))
    };
    for event in reports.events().expect("reclamation") {
        assert!(
            matches!(event, Reclaimed::AcceptRoute {
                cause, flow: Flow::Last, ..
            } if *cause == expected),
            "reclamation: {reports:?}"
        );
    }
}
