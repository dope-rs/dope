pub mod common;

use {
    common::{
        manifold::{
            listener::{
                defer::Profile,
                finish::close::{script, wire::Wire},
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
        executor::{Build as _, session::Session},
        io::socket,
    },
    dope_manifold::{
        app::{env::Bundle, receive},
        network::listener::{self, config, conn::deadline::Kind, handler, topology},
    },
    dope_net::{link::egress, tcp::Tcp},
    dope_runtime::random,
    dope_test::{
        fibers,
        harness::{
            observe::Trace,
            peer::Peer,
            signals::{Gate, Progress as _},
        },
        reclaim::Reports,
    },
    o3::base::time::Positive,
    std::time::Duration,
};

#[test]
fn wait_keeps_deadlines() {
    for (draining, abandon) in [(false, false), (true, false), (false, true)] {
        let faults = Trace::new();
        let entered = Gate::new();
        let release = Gate::new();
        let received = Gate::new();
        let closed = Gate::new();
        let layout = topology::Layout::<KeyTag<0>, receive::Borrowed>::new(Capacity::fixed::<1>());
        let settings = layout
            .include_in(Needs::new())
            .expect("listener resources")
            .resolve::<Profile>()
            .expect("listener settings");
        let mut reports = Reports::<_>::new(settings, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

        ().run(
            settings,
            (),
            (),
            &mut reports,
            |(), _, core| {
                let config = config::Prepared {
                    connections: Capacity::fixed::<1>(),
                    per_ip: None,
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
                let install = listener::Install::<KeyTag<0>, Bundle<Tcp, Wire, Profile>, _>::new(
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
                        payload: (!draining).then(|| b"R".to_vec()),
                        close: closed.clone(),
                        chunk: Some(received.clone()),
                        timeout: Some(if draining { Kind::Drain } else { Kind::Send }),
                        abandon,
                    };
                    let watch = listener::Watch::new();
                    let prepared = install
                        .prepare::<_, _, _>(hash, core.driver())
                        .expect("listener installation");
                    let server = prepared
                        .build(app, &watch, core.driver())
                        .expect("listener installation");

                    let addr = server.local_addr();
                    let start = core.driver().driver_ref().clock().now().into();
                    let bounded =
                        Session::run_at(core, server, start, Duration::from_secs(2), |app| {
                            let peer = Peer::at(addr).try_connect().expect("connect peer");
                            peer.write_all(b"REQ").expect("write request");
                            app.drive_on(
                                (start, Duration::from_secs(1)),
                                Until(|| (if abandon { &entered } else { &received }).hits() >= 1),
                            )
                            .expect("initial listener progress");
                            let begin = start
                                .try_add(Duration::from_millis(if abandon {
                                    50
                                } else if draining {
                                    21
                                } else {
                                    0
                                }))
                                .expect("close coordinate");
                            app.drive_on(
                                (begin, Duration::from_secs(1)),
                                Until(|| {
                                    (if abandon { &received } else { &entered }).hits()
                                        >= (if abandon { 2 } else { 1 })
                                }),
                            )
                            .expect("close waits for wire storage");
                            assert_eq!(closed.hits(), 0);
                            let due = start
                                .try_add(Duration::from_millis(if draining { 42 } else { 101 }))
                                .expect("deadline coordinate");
                            let bounded = app
                                .drive_on(
                                    (due, Duration::from_millis(200)),
                                    Until(|| closed.hits() >= 1),
                                )
                                .is_ok();
                            assert_eq!(release.hits(), 0);
                            release.hit();
                            bounded
                        })
                        .expect("listener teardown");
                    assert!(bounded, "close wait lost its deadline; draining={draining}");
                }
            },
            |native| native.expect("native lifecycle"),
        );
        assert!(reports.events().expect("reclaimed events").is_empty());
        let observed = faults.values().expect("listener observations");
        assert!(observed.is_empty(), "{observed:?}");
    }
}

#[test]
fn shutdown_keeps_deadline() {
    let entered = Gate::new();
    let release = Gate::new();
    let received = Gate::new();
    let closed = Gate::new();
    let faults = Trace::new();
    let setup = Listener::<receive::Borrowed>::new::<1>(Default::default()).direct(1);
    let (logic, wire) = (
        script::App {
            faults: &faults,
            payload: None,
            close: closed.clone(),
            chunk: Some(received.clone()),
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
        let result = ().run(
            config,
            (),
            (),
            &mut reports,
            |(), _, session| {
                let watch = listener::Watch::new();
                let native = setup
                    .try_build::<KeyTag<0>, _, Bundle<Tcp, Wire, Profile>, _>(
                        logic,
                        wire,
                        &watch,
                        session.driver(),
                    )
                    .map_err(Failure::Install)?;
                Session::run_for(session, native, Duration::from_secs(2), |case| {
                    let peer = Peer::at(case.inspect().local_addr())
                        .try_connect()
                        .expect("connect peer");
                    peer.write_all(b"REQ").expect("write request");
                    fibers::TEST
                        .try_wait(case, &received, 1)
                        .expect("receive request");
                    peer
                })
                .map_err(Failure::Application)
            },
            |native| native.expect("native lifecycle"),
        );
        (result, reports)
    };
    assert_ne!(entered.hits(), 0, "shutdown reaches the held wire");
    assert_eq!(release.hits(), 0);
    let _peer = result.expect("shutdown keeps send deadline");
    assert_eq!(closed.hits(), 1);
    let observed = faults.values().expect("listener observations");
    assert!(observed.is_empty(), "{observed:?}");
}
