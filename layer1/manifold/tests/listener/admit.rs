use dope_core::executor::root::Runner as _;
use dope_core::{Backend, dope_sys::io::socket::accept::Batch as _};
use dope_manifold::network::listener::{native, topology};
use dope_test::harness::Executor;
use dope_test::harness::GUARD;
use dope_test::turn::Reach as _;
use {
    crate::common::{
        manifold::listener::{
            CancelAt, Exhaustion, Trace,
            probes::{Allocation, Runtime, Wire},
            trace::{self, Active, App, Connect, One, Refusal as _, Turns},
        },
        scenario::case::Listener,
    },
    dope_core::{
        dope_sys::io::reactor::{complete::flags::Flow, event::Reclaimed},
        driver::route::{FrameworkTag, KeyTag, Tag, kind},
        executor::session::PROPAGATE,
        io::socket::{self, option},
    },
    dope_manifold::{
        app::env::{
            Bundle,
            quota::{PerIp, Standard},
        },
        network::{listener, wire::Identity},
        timing::Throughput,
    },
    dope_net::tcp::{StreamConfig, Tcp},
    dope_runtime::random,
    dope_test::{
        harness::{
            peer::Peer,
            signals::{Gate, LocalGate, Progress as _},
        },
        reclaim::Reports,
    },
    o3::depot::capacity::Count,
    std::{
        cell::Cell,
        env::consts,
        net::{Ipv4Addr, Ipv6Addr},
        rc::Rc,
        time::Duration,
    },
};

#[test]
fn readiness_activates() {
    activate::<native::Fixed>();
    if Backend::batch().is_some() {
        activate::<native::Ordinary>();
    }
}

fn activate<N: native::Listen<Tcp>>() {
    let bound =
        socket::Listener::bind((Ipv6Addr::LOCALHOST, 0).into()).expect("prebind IPv6 listener");
    for source in [None, Some(bound)] {
        let gate = Gate::new();
        let expected = Cell::new(None);
        let mut setup = Listener::new::<8>(Default::default())
            .per_ip(PerIp::UNLIMITED)
            .stream(StreamConfig {
                keep_alive: Some(option::Switch::On),
                ..Default::default()
            });
        let local = source.as_ref().map(socket::Listener::local_addr);
        setup.bound = source;
        let logic = Active::<N, _> {
            _native: Default::default(),
            gate: gate.clone(),
            peer: &expected,
        };
        setup
            .run::<Bundle<Tcp, Identity, Throughput, Throughput, Standard, N>, _, _, _>(
                logic,
                Identity,
                |case| {
                    let address = case.inspect().local_addr();
                    if let Some(local) = local {
                        assert_ne!(local.port(), 0);
                        assert_eq!(address, local);
                    } else {
                        assert_eq!(address.ip(), Ipv4Addr::LOCALHOST);
                    }
                    let peer = Peer::at(address)
                        .try_connect()
                        .expect("connect acceptance peer");
                    let remote = peer.local_addr().expect("peer socket address");
                    assert_eq!(remote.ip(), address.ip());
                    expected.set(Some(remote));
                    case.reach(&gate, 1);
                    assert_eq!(gate.hits(), 1);
                    assert!(expected.get().is_none());
                    assert_eq!(peer.peer_addr().expect("listener address"), address);
                },
            )
            .expect("listener lifecycle");
    }
}

#[test]
fn accepts_once() {
    for no_delay in [None, Some(option::Switch::On)] {
        let trace = Rc::new(trace::Trace::default());
        let gate = Gate::new();
        let setup = Listener::new::<64>(Default::default())
            .per_ip(PerIp::UNLIMITED)
            .stream(StreamConfig {
                no_delay,
                ..Default::default()
            });
        let (logic, wire) = (
            App::<false> {
                trace: trace.clone(),
                gate: gate.clone(),
            },
            Identity,
        );
        setup
            .run::<Bundle<Tcp, Identity, Throughput>, _, _, _>(logic, wire, |case| {
                let peer = (Peer::at(case.inspect().local_addr()).try_connect())
                    .expect("connect acceptance peer");
                case.reach(&gate, 1);

                assert_eq!(trace.accepted.get(), 1, "accept must fire exactly once");
                assert!(
                    matches!(peer.peer_addr(), Ok(addr) if addr == case.inspect().local_addr())
                );
            })
            .expect("listener lifecycle");
    }
}

#[test]
fn shutdown_cancels_tuning() {
    use std::net::TcpStream;

    if consts::OS != "linux" {
        return;
    }
    let app = Rc::new(trace::Trace::default());
    let mut disp = Trace::default();
    let tuning = LocalGate::new();
    let config = One::driver();
    let config = config.expect("resolve listener cancellation driver settings");

    Executor::audit(
        config,
        [<FrameworkTag<kind::Any> as Tag>::ROUTE],
        |sess, domains, seed| {
            let hash = random::HashState::new(sess.driver(), listener::Domain::DEFAULT);

            let mut listener = One::config();
            listener.stream = StreamConfig {
                keep_alive: Some(option::Switch::On),
                ..Default::default()
            };
            let install = topology::Install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>::new(
                listener, Identity,
            );
            let logic = App::<false> {
                trace: Rc::clone(&app),
                gate: Gate::new(),
            };
            let watch = listener::Watch::new();
            let prepared = install
                .prepare::<_, _, _>(hash, sess.driver(), crate::common::route(seed))
                .expect("open cancellation listener");
            let server = prepared
                .build(logic, &watch, sess.driver(), domains)
                .expect("open cancellation listener");
            let addr = server.local_addr();
            let result = PROPAGATE.run(
                sess,
                CancelAt::Tuning(&mut disp, tuning.handle()).install(server),
                Duration::from_secs(2),
                |host| {
                    let peer = TcpStream::connect(addr).expect("connect cancellation peer");
                    host.reach(&tuning.handle(), 1);
                    assert!(matches!(peer.peer_addr(), Ok(observed) if observed == addr));
                },
            );
            assert!(result.is_ok(), "run cancellation test application");
        },
    );

    assert_eq!(disp.accepts, 1);
    assert_eq!(tuning.handle().hits(), 1);
    assert!(disp.tuned == Some(Count::EMPTY));
    assert_eq!(app.accepted.get(), 0);
}

#[test]
fn recovers_exhaustion() {
    use crate::common::manifold::root::Until;
    use dope_core::driver::{
        route::table::conn::Capacity,
        settings::{Resource as _, claim::Needs},
    };
    use dope_manifold::app::receive;

    let layout =
        topology::Layout::<KeyTag<0>, receive::Delivery<receive::Borrowed, false, false>>::new(
            Capacity::fixed::<1>(),
        );
    let config = layout
        .include_in(Needs::new())
        .expect("listener resources")
        .resolve::<Throughput>()
        .expect("listener settings");

    let reports = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    let retained = LocalGate::new();
    let failures = Gate::new();
    let accepted = Gate::new();
    let app = Rc::new(trace::Trace::default());

    let mut report = Exhaustion {
        reports,
        failures: &failures,
    };
    Executor((), config)
        .try_run(&mut report, |session, domains, seed| {
            let hash = random::HashState::new(session.driver(), listener::Domain::DEFAULT);
            let mut config = One::config();
            config.stream = StreamConfig::default();
            let install = topology::Install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>::new(
                config, Identity,
            );
            let logic = App::<false> {
                trace: app.clone(),
                gate: accepted.clone(),
            };
            let watch = listener::Watch::new();
            let prepared = install
                .prepare::<_, _, _>(hash, session.driver(), crate::common::route(seed))
                .expect("listener installation");
            let server = prepared
                .build(logic, &watch, session.driver(), domains)
                .expect("listener installation");
            let addr = server.local_addr();
            let start = session.driver().driver_ref().clock().now().into();
            PROPAGATE
                .run(
                    session,
                    CancelAt::Retain(Cell::new(None), retained.handle()).install(server),
                    (start, Duration::from_secs(2)),
                    |host| {
                        let mut peers = vec![Peer::at(addr).try_connect().expect("retained peer")];
                        host.run_turns(
                            (start, Duration::from_secs(1)),
                            Until(|| retained.handle().hits() >= 1),
                        )
                        .expect("retain accepted slot");
                        peers.push(Peer::at(addr).try_connect().expect("waiting peer"));
                        host.run_turns(
                            (start, Duration::from_secs(1)),
                            Until(|| failures.hits() >= 1),
                        )
                        .expect("native resource failure");
                        assert_eq!(accepted.hits(), 0);
                        assert_eq!(failures.hits(), 1);
                        peers.push(Peer::at(addr).try_connect().expect("retry peer"));
                        let before = start
                            .try_add(Duration::from_millis(9))
                            .expect("before retry");
                        host.run_turns(
                            (before, Duration::from_secs(1)),
                            Until(|| failures.hits() >= 1),
                        )
                        .expect("cooldown fixed point");
                        assert_eq!(failures.hits(), 1, "no accept retry before deadline");
                        let due = start
                            .try_add(Duration::from_millis(10))
                            .expect("retry deadline");
                        host.run_turns(
                            (due, Duration::from_secs(1)),
                            Until(|| failures.hits() >= 2),
                        )
                        .expect("bounded resource retry");
                        assert_eq!(failures.hits(), 2);
                        {
                            let slot = match &host.inspect().get_ref().state {
                                CancelAt::Retain(slot, _) => slot.take(),
                                _ => None,
                            };
                            let (flow, accepted) = slot.expect("retain the exact accepted slot");
                            assert_eq!(flow, Flow::More, "retain only a multishot prefix");
                            drop(accepted.expect("first native accept"));
                        }
                        peers.push(Peer::at(addr).try_connect().expect("recovery peer"));
                        let due = start
                            .try_add(Duration::from_millis(20))
                            .expect("recovery deadline");
                        host.run_turns(
                            (due, Duration::from_secs(1)),
                            Until(|| accepted.hits() >= 1),
                        )
                        .expect("same listener recovers");
                        assert_eq!(failures.hits(), 2);
                        assert_eq!(accepted.hits(), 1);
                    },
                )
                .expect("listener retirement");
        })
        .expect("native lifecycle");

    let events = report.reports.events().expect("reclaimed events");
    assert_eq!(events.len(), 2);
    assert!(
        events.iter().all(|event| {
            matches!(event, Reclaimed::AcceptRoute { cause, .. } if cause.is_resource())
        }),
        "{events:?}"
    );
}

#[test]
fn finite_capture_and_book() {
    use dope_core::driver::route::table::conn::Capacity;
    use dope_manifold::{app::env::quota::Family as _, network::listener::handler::For};

    let one = Capacity::fixed::<1>();
    for (limit, capacity, expected) in [
        (PerIp::UNLIMITED, one, (false, false)),
        (PerIp::fixed::<1>(), one, (true, false)),
        (PerIp::fixed::<2>(), one, (true, false)),
        (PerIp::fixed::<1>(), Capacity::fixed::<2>(), (true, true)),
    ] {
        Executor::audit(
            One::driver().expect("driver settings"),
            [<FrameworkTag<kind::Any> as Tag>::ROUTE],
            |session, _: &mut (), seed| {
                let hash = random::HashState::new(session.driver(), listener::Domain::DEFAULT);
                let quota = socket::Inet::quota::<KeyTag<0>, Standard>(
                    Some(limit),
                    capacity,
                    hash,
                    crate::common::route(seed).split().1.token(),
                )
                .expect("quota");
                let (capture, peers) = <() as For<socket::Inet>>::select::<KeyTag<0>>(quota);
                assert_eq!((capture, peers.is_some()), expected);
            },
        );
    }
}

#[test]
fn colliding_ip_seats() {
    use crate::common::manifold::root::Until;
    use dope_manifold::app::receive::{Borrowed, Delivery};
    use o3::depot::map::Plan;
    use std::{hash::BuildHasher as _, net::IpAddr};

    if consts::OS != "linux" {
        return;
    }
    const CAPACITY: usize = 3;
    const BUCKETS: usize = Plan::fixed::<CAPACITY>().buckets();
    type Environment = Bundle<Tcp, Identity, Throughput>;
    let setup = Listener::<Delivery<Borrowed, false, false>>::new::<CAPACITY>(Default::default())
        .per_ip(PerIp::fixed::<1>());
    let settings = setup
        .settings::<KeyTag<0>, Environment>()
        .expect("settings");
    Executor::audit(
        settings,
        [<FrameworkTag<kind::Any> as Tag>::ROUTE],
        |session, domains, seed| {
            let hash = random::HashState::new(session.driver(), listener::Domain::DEFAULT);
            let mut homes = [None; BUCKETS];
            let (first, second) = (1..=BUCKETS + 1)
                .find_map(|suffix| {
                    let ip = IpAddr::from([127, 0, 0, u8::try_from(suffix).expect("loopback")]);
                    let home = hash.hash_one(ip) as usize & (BUCKETS - 1);
                    homes[home].replace(ip).map(|old| (old, ip))
                })
                .expect("more addresses than buckets");
            let trace = Rc::new(trace::Trace::default());
            let gate = Gate::new();
            let logic = App::<false> {
                trace: trace.clone(),
                gate: gate.clone(),
            };
            let watch = listener::Watch::new();
            let server = setup
                .into_install::<KeyTag<0>, Environment, _>(Identity)
                .prepare::<_, _, _>(hash, session.driver(), crate::common::route(seed))
                .expect("prepare listener")
                .build(logic, &watch, session.driver(), domains)
                .expect("build listener");
            let address = Peer::at(server.local_addr());
            PROPAGATE
                .run(session, server, Duration::from_secs(2), |case| {
                    let left = address.connect_from((first, 0).into()).expect("first IP");
                    case.reach(&gate, 1);
                    let right = address.connect_from((second, 0).into()).expect("second IP");
                    case.reach(&gate, 2);
                    drop(left);
                    case.reach(&trace.closed, 1);
                    let excess = address
                        .connect_from((second, 0).into())
                        .expect("survivor IP");
                    excess.nonblock(true);
                    case.run_turns(GUARD, Until(|| excess.is_declined()))
                        .expect("survivor still occupies quota after backshift");
                    assert_eq!(gate.hits(), 2);
                    let left = address
                        .connect_from((first, 0).into())
                        .expect("reuse first IP");
                    case.reach(&gate, 3);
                    drop(right);
                    case.reach(&trace.closed, 2);
                    let right = address
                        .connect_from((second, 0).into())
                        .expect("reuse second IP");
                    case.reach(&gate, 4);
                    drop((left, right));
                    case.reach(&trace.closed, 4);
                    assert_eq!(trace.accepted.get(), 4);
                })
                .expect("listener lifecycle");
        },
    );
}

#[test]
fn ip_release_keeps_peers() {
    let trace = Rc::new(trace::Trace::default());
    let gate = Gate::new();
    let setup = Listener::new::<8>(Default::default()).per_ip(PerIp::fixed::<2>());
    let (logic, wire) = (
        App::<false> {
            trace: trace.clone(),
            gate: gate.clone(),
        },
        Identity,
    );
    setup
        .run::<Bundle<Tcp, Identity, Throughput>, _, _, _>(logic, wire, |case| {
            let mut peers = case
                .inspect()
                .local_addr()
                .connect_n(2)
                .expect("fill IP quota");
            case.reach(&gate, 2);
            peers.truncate(1);
            case.reach(&trace.closed, 1);
            peers.push(
                Peer::at(case.inspect().local_addr())
                    .try_connect()
                    .expect("replace one peer"),
            );
            case.reach(&gate, 3);
            peers.push(
                Peer::at(case.inspect().local_addr())
                    .try_connect()
                    .expect("excess peer socket"),
            );
            assert!(case.run_turns((), Turns(64)).is_ok());
            assert_eq!(
                trace.accepted.get(),
                3,
                "the surviving peer still occupies quota"
            );
            peers.clear();
            case.reach(&trace.closed, 3);
            let mut peers = case
                .inspect()
                .local_addr()
                .connect_n(2)
                .expect("reuse the retired IP entry");
            case.reach(&gate, 5);
            assert_eq!(
                trace.accepted.get(),
                5,
                "last release retires the exact IP entry"
            );
            peers.clear();
            case.reach(&trace.closed, 5);
        })
        .expect("listener lifecycle");
}

#[test]
fn admission_ignores_timing() {
    let trace = Rc::new(trace::Trace::default());
    let gate = Gate::new();
    let setup = Listener::new::<64>(Default::default());
    let (logic, wire) = (
        App::<false> {
            trace: trace.clone(),
            gate: gate.clone(),
        },
        Identity,
    );
    setup
        .run::<Bundle<Tcp, Identity, Throughput, Throughput, One>, _, _, _>(logic, wire, |case| {
            let mut peers =
                (case.inspect().local_addr().connect_n(2)).expect("connect quota peers");
            case.reach(&gate, 1);
            assert!(case.run_turns((), Turns(64)).is_ok());
            assert_eq!(trace.accepted.get(), 1);
            peers.clear();
        })
        .expect("listener lifecycle");
}

#[test]
fn rejects_then_admits() {
    rejects::<native::Fixed>();
    if Backend::batch().is_some() {
        rejects::<native::Ordinary>();
    }
}

fn rejects<N: native::Listen<Tcp>>() {
    let app = Allocation::<N>::new(true);
    let [wire_err, app_err, accepted, closed] = [
        &app.open_failed,
        &app.build_failed,
        &app.accepted,
        &app.closed,
    ]
    .map(Clone::clone);
    Listener::new::<8>(Default::default())
        .per_ip(PerIp::fixed::<1>())
        .stream(StreamConfig {
            keep_alive: Some(option::Switch::On),
            ..Default::default()
        })
        .run::<Bundle<Tcp, Wire, Throughput, Throughput, Standard, N>, _, _, _>(
            app,
            Runtime(Cell::new(true)),
            |case| {
                let addr = case.inspect().local_addr();
                let peers = [&wire_err, &app_err, &accepted].map(|gate| {
                    assert_eq!([accepted.hits(), closed.hits()], [0; 2]);
                    let peer = Peer::at(addr)
                        .try_connect()
                        .expect("connect admission peer");
                    case.reach(gate, 1);
                    peer
                });
                case.reach(&closed, 1);
                for peer in peers {
                    assert!(matches!(peer.peer_addr(), Ok(observed) if observed == addr));
                }
            },
        )
        .expect("listener lifecycle");
    assert_eq!(
        [&wire_err, &app_err, &accepted, &closed].map(|gate| gate.hits()),
        [1; 4]
    );
}

#[test]
fn ordinary_option_error() {
    for limit in [PerIp::fixed::<1>(), PerIp::fixed::<2>()] {
        rejects_option(limit, None);
        let bound = socket::Listener::bind(([127, 0, 0, 1], 0).into()).expect("prebound");
        rejects_option(limit, Some(bound));
    }
}

fn rejects_option(limit: PerIp, bound: Option<socket::Listener>) {
    use crate::common::scenario::case::Failure;
    use dope_core::{Errno, dope_sys::io::reactor::complete::flags::Flow, io::event::net::accept};
    use dope_manifold::network::listener::native::Ordinary;
    let app = Allocation::<Ordinary>::new(false);
    let owner = Rc::downgrade(&app.reject);
    let [built, accepted, closed, retired] =
        [&app.built, &app.accepted, &app.closed, &app.retired].map(Clone::clone);
    let mut setup = Listener::new::<1>(Default::default())
        .per_ip(limit)
        .stream(StreamConfig {
            keep_alive_retries: Some(
                option::Retries::try_from(i32::MAX as u32).expect("ABI value"),
            ),
            ..Default::default()
        });
    setup.bound = bound;
    let result = setup
        .run::<Bundle<Tcp, Wire, Throughput, Throughput, Standard, Ordinary>, _, _, _>(
            app,
            Runtime(Cell::new(false)),
            |case| {
                let address = Peer::at(case.inspect().local_addr());
                for count in 1..=2 {
                    let peer = address.try_connect().expect("connect peer");
                    case.reach(&built, count);
                    peer.read_wait(Some(GUARD)).expect("close timeout");
                    assert!(
                        Peer::try_read_all(&peer)
                            .expect("option failure closed socket")
                            .is_empty()
                    );
                    assert_eq!(owner.strong_count(), 1);
                }
            },
        );
    if Backend::batch().is_none() {
        use dope_core::io::socket::raw::BindError;
        use dope_manifold::app::creation::Error;
        assert!(matches!(
            result,
            Err(Failure::Install(Error::OrdinaryListener(
                BindError::Unsupported
            )))
        ));
        return;
    }
    let Err(Failure::Reclaim(Ok(reported))) = result else {
        panic!("missing option failures");
    };
    assert_eq!(reported.len(), 2);
    assert!(reported.iter().all(|event| matches!(
        event,
        Reclaimed::AcceptRoute {
            cause: accept::Failure::Option(Errno::INVALID_ARGUMENT),
            flow: Flow::Last,
            ..
        }
    )));
    assert_eq!(
        [built, accepted, closed, retired].map(|gate| gate.hits()),
        [2, 0, 0, 0]
    );
}
