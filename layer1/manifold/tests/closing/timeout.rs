use dope_core::executor::root::Runner as _;
use dope_test::harness::Executor;
use dope_test::turn::Reach as _;
use {
    crate::common::{
        manifold::{
            listener::{
                defer::Profile,
                finish::close::{script, wire::Wire},
                trace::Refusal as _,
            },
            root::Until,
        },
        scenario::case::{Failure, Listener},
    },
    dope_core::{
        driver::{
            route::{FrameworkTag, KeyTag, Tag, kind, table::conn::Capacity},
            settings::{Resource as _, claim::Needs},
        },
        executor::session::PROPAGATE,
        io::socket,
    },
    dope_manifold::{
        app::{
            env::{Bundle, quota::PerIp},
            receive,
        },
        network::listener::{self, config, conn::deadline::Kind, handler, topology},
    },
    dope_net::{link::egress, tcp::Tcp},
    dope_runtime::random,
    dope_test::{
        harness::{
            observe::Trace,
            peer::Peer,
            signals::{Gate, LocalGate, Progress as _},
        },
        reclaim::Reports,
    },
    o3::base::time::Positive,
    std::time::Duration,
};

#[test]
fn wait_keeps_deadlines() {
    for (draining, abandon, quota) in [
        (false, false, false),
        (true, false, false),
        (false, true, false),
        (true, false, true),
    ] {
        let slots = if quota {
            Capacity::fixed::<2>()
        } else {
            Capacity::fixed::<1>()
        };
        let faults = Trace::new();
        let entered = Gate::new();
        let release = Gate::new();
        let gates: [LocalGate; 2] = Default::default();
        let [received, closed] = gates.each_ref().map(LocalGate::handle);
        let layout = topology::Layout::<
            KeyTag<0>,
            receive::Delivery<receive::Borrowed, false, false>,
        >::new(slots);
        let settings = layout
            .include_in(Needs::new())
            .expect("listener resources")
            .resolve::<Profile>()
            .expect("listener settings");
        Executor::audit(
            settings,
            [<FrameworkTag<kind::Any> as Tag>::ROUTE],
            |core, domains, seed| {
                let config = config::Prepared {
                    connections: slots,
                    per_ip: quota.then(PerIp::fixed::<1>),
                    direct_flights: usize::from(!abandon).into(),
                    bind: ([127, 0, 0, 1], 0).into(),
                    backlog: socket::Backlog::fixed::<1>(),
                    stream: Default::default(),
                    transport: Default::default(),
                    egress: egress::Config::shared(if abandon {
                        egress::Credit::fixed::<2, 32768>()
                    } else {
                        egress::Credit::fixed::<0, 0>()
                    }),
                };
                let hash = random::HashState::new(core.driver(), listener::Domain::DEFAULT);
                let wire = Wire::waiting(entered.clone(), release.clone());
                let install = topology::Install::<KeyTag<0>, Bundle<Tcp, Wire, Profile>, _>::new(
                    config, wire,
                )
                .with_timing(if abandon {
                    handler::Timing::Timeout(Duration::from_millis(50))
                } else {
                    handler::Timing::Disabled
                });
                let install = if draining {
                    install.with_life(handler::Lifetime::graceful(
                        Positive::from_millis::<20>(),
                        Positive::from_millis::<20>(),
                    ))
                } else {
                    install
                };
                {
                    let app = script::App {
                        faults: &faults,
                        payload: (!draining).then_some(b"R"),
                        close: closed,
                        chunk: Some(received),
                        timeout: (!quota).then_some(if draining {
                            Kind::Drain
                        } else {
                            Kind::Send
                        }),
                        abandon,
                    };
                    let watch = listener::Watch::new();
                    let prepared = install
                        .prepare::<_, _, _>(hash, core.driver(), crate::common::route(seed))
                        .expect("listener installation");
                    let server = prepared
                        .build(app, &watch, core.driver(), domains)
                        .expect("listener installation");

                    let addr = server.local_addr();
                    let start = core.driver().driver_ref().clock().now().into();
                    let bounded = PROPAGATE
                        .run(core, server, (start, Duration::from_secs(2)), |app| {
                            let peer = Peer::at(addr).try_connect().expect("connect peer");
                            peer.write_all(b"REQ").expect("write request");
                            let offset = match (abandon, draining) {
                                (true, _) => 50,
                                (_, true) => 21,
                                _ => 0,
                            };
                            let begin = start
                                .try_add(Duration::from_millis(offset))
                                .expect("close coordinate");
                            let count = if abandon { 2 } else { 1 };
                            for (at, wire) in [(start, abandon), (begin, !abandon)] {
                                let window = (at, Duration::from_secs(1));
                                if wire {
                                    app.run_turns(window, Until(|| entered.hits() >= 1))
                                        .expect("close waits for wire storage");
                                } else {
                                    app.run_turns(window, Until(|| received.hits() >= count))
                                        .expect("listener progress");
                                }
                            }
                            if quota {
                                let excess = Peer::at(addr).try_connect().expect("same-IP peer");
                                excess.nonblock(true);
                                app.run_turns(
                                    (begin, Duration::from_secs(1)),
                                    Until(|| excess.is_declined()),
                                )
                                .expect("refuse while terminal send is pending");
                                assert_eq!(app.inspect().len().get(), 1);
                            }
                            assert_eq!(closed.hits(), 0);
                            let due = start
                                .try_add(Duration::from_millis(if draining { 42 } else { 101 }))
                                .expect("deadline coordinate");
                            let bounded = app
                                .run_turns(
                                    (due, Duration::from_millis(200)),
                                    Until(|| closed.hits() >= 1),
                                )
                                .is_ok();
                            assert_eq!(release.hits(), 0);
                            release.hit();
                            if quota {
                                assert_eq!(closed.hits(), 1);
                                let next = Peer::at(addr).try_connect().expect("same-IP reuse");
                                next.write_all(b"R").expect("replacement request");
                                app.run_turns(
                                    (due, Duration::from_secs(1)),
                                    Until(|| received.hits() == 2),
                                )
                                .expect("readmit after logical close");
                            }
                            bounded
                        })
                        .expect("listener teardown");
                    assert!(bounded, "close wait lost its deadline; draining={draining}");
                }
            },
        );
        let observed = faults.values().expect("listener observations");
        assert!(observed.is_empty(), "{observed:?}");
    }
}

#[test]
fn shutdown_keeps_deadline() {
    let entered = Gate::new();
    let release = Gate::new();
    let gates: [LocalGate; 2] = Default::default();
    let [received, closed] = gates.each_ref().map(LocalGate::handle);
    let faults = Trace::new();
    let setup = Listener::<receive::Delivery<receive::Borrowed, false, false>>::new::<1>(
        Default::default(),
    )
    .direct(1);
    let (logic, wire) = (
        script::App {
            faults: &faults,
            payload: None,
            close: closed,
            chunk: Some(received),
            timeout: Some(Kind::Send),
            abandon: false,
        },
        Wire::waiting(entered.clone(), release.clone()),
    );
    let config = setup
        .settings::<KeyTag<0>, Bundle<Tcp, Wire, Profile>>()
        .expect("listener layout");
    let (result, _reports) = {
        let mut reports = Reports::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        let result = Executor((), config)
            .try_run(&mut reports, |session, domains, seed| {
                let watch = listener::Watch::new();
                let native = setup
                    .try_build::<KeyTag<0>, _, Bundle<Tcp, Wire, Profile>, _>(
                        logic,
                        wire,
                        &watch,
                        session.driver(),
                        crate::common::route(seed),
                        domains,
                    )
                    .map_err(Failure::Install)?;
                PROPAGATE
                    .run(session, native, Duration::from_secs(2), |case| {
                        let peer = Peer::at(case.inspect().local_addr())
                            .try_connect()
                            .expect("connect peer");
                        peer.write_all(b"REQ").expect("write request");
                        case.reach(&received, 1);
                        peer
                    })
                    .map_err(Failure::Application)
            })
            .expect("native lifecycle");
        (result, reports)
    };
    assert_ne!(entered.hits(), 0, "shutdown reaches the held wire");
    assert_eq!(release.hits(), 0);
    let _peer = result.expect("shutdown keeps send deadline");
    assert_eq!(closed.hits(), 1);
    let observed = faults.values().expect("listener observations");
    assert!(observed.is_empty(), "{observed:?}");
}
