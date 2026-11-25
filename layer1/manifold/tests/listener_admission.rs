pub mod common;

use common::manifold::listener::reached;

use std::{cell::Cell, rc::Rc, time::Duration};

use common::{
    manifold::listener::{
        Cancel, CancelAt, Trace,
        probes::{Allocation, Opening, Runtime, Wire},
        trace::{self, Active, App, Connect, One, Turns},
    },
    scenario::case::listener::Listener,
};
use dope_core::{
    driver::{
        route::{FrameworkTag, KeyTag, Tag, kind},
    },
    io::socket::option,
};
use dope_manifold::{
    app::{
        Host,
        env::{Bundle, quota::PerIp},
    },
    network::listener,
    timing::Throughput,
};
use dope_net::tcp::{StreamConfig, Tcp};
use dope_manifold::network::wire::{Identity, domain};
use dope_runtime::executor::session::Completion;
use dope_test::{
    fibers,
    harness::{
        observe,
        peer::Peer,
        signals::{Gate, Progress as _},
    },
    reclaim::Reports,
};

fn observe(event: trace::Event<'_, '_, KeyTag<0>>) {
    match event {
        trace::Event::Accept(state) => assert!(matches!(state, trace::Connection::Opening)),
        trace::Event::Close(state, current) => assert!(
            matches!(state, trace::Connection::Accepted(id) if *id == current),
            "only the original accepted connection may enter application close"
        ),
    }
}

#[test]
fn readiness_activates() {
    let hits = Rc::new(Cell::new(0));
    let gate = Gate::new();
    let scenario_listener = Listener::new::<8>(Default::default()).per_ip(PerIp::UNLIMITED);
    let (scenario_application, scenario_wire) = (
        Active {
            hits: Rc::clone(&hits),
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
        let peer = (Peer::at(case.addr()).try_connect()).expect("connect acceptance peer");
        reached(case.try_wait(&gate, 1), gate.hits(), 1);
        assert_eq!(hits.get(), 1);
        assert!(matches!(peer.peer_addr(), Ok(addr) if addr == case.addr()));
    },
        )
    }),
);
}

#[test]
fn accepts_once() {
    for no_delay in [None, Some(option::Switch::On)] {
        let trace = Rc::new(trace::Trace::default());
        let gate = Gate::new();
        let scenario_listener = Listener::new::<64>(Default::default())
            .per_ip(PerIp::UNLIMITED)
            .stream(StreamConfig {
                no_delay,
                ..Default::default()
            });
        let (scenario_application, scenario_wire) = (
            App {
                trace: trace.clone(),
                gate: gate.clone(),
                observe,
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
            let peer =
                (Peer::at(case.addr()).try_connect()).expect("connect acceptance peer");
            reached(case.try_wait(&gate, 1), gate.hits(), 1);

            assert_eq!(trace.accepted.get(), 1, "accept must fire exactly once");
            assert!(matches!(peer.peer_addr(), Ok(addr) if addr == case.addr()));
        },
        )
    }),
);
    }
}

#[test]
#[ignore = "requires native asynchronous tuning"]
fn shutdown_cancels_tuning() {
    use std::net::TcpStream;

    assert_eq!(std::env::consts::OS, "linux");
    let mut finish = Completion::new();
    let app = Rc::new(trace::Trace::default());
    let disp = Rc::new(Trace::default());
    let tuning = Gate::new();
    let config = One::driver();
    let config = config.expect("resolve listener cancellation driver settings");

    let mut reports = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    dope_test::scope::Driver::new(config).run(
        (),
        dope_test::scope::Run::new(|_, mut sess| {
            let hash =
                dope_runtime::random::HashState::new(&sess.driver(), listener::Domain::DEFAULT);

            let listener_install = listener::Install::<
                KeyTag<0>,
                Bundle<Tcp, Identity, Throughput>,
                _,
            >::new(One::config(), domain::Local::new(Identity));
            let listener_application = App {
                trace: Rc::clone(&app),
                gate: Gate::new(),
                observe,
            };
            let listener_watch = listener::Watch::new();
            let listener_prepared = listener_install
                .prepare::<_, _, _>(hash, &mut sess.driver())
                .expect("open cancellation listener");
            let server = listener_prepared
                .build(listener_application, &listener_watch, &mut sess.driver())
                .expect("open cancellation listener");
            let addr = server.local_addr();
            let result = sess.with_quiesce(
                &mut finish,
                Host::new(Cancel {
                    listener: server,
                    at: CancelAt::Tuning,
                    trace: Rc::clone(&disp),
                    gate: tuning.clone(),
                }),
                Duration::from_secs(2),
                |mut host| {
                    let peer = (TcpStream::connect(addr)).expect("connect cancellation peer");
                    reached(
                        fibers::TEST.try_wait(&mut host, &tuning, 1),
                        tuning.hits(),
                        1,
                    );
                    assert!(matches!(peer.peer_addr(), Ok(observed) if observed == addr));
                },
            );
            assert!(result.is_ok(), "run cancellation test application");
        }),
        |event| reports.push(event),
        crate::common::scenario::case::checked,
    );
    assert!(
        reports.events().expect("reclaimed events").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );

    assert_eq!(disp.accepts(), 1);
    assert_eq!(disp.tunings(), 1);
    assert!((disp.tuned()) == (Some(o3::depot::capacity::Count::EMPTY)));
    assert_eq!(app.accepted.get(), 0);
}

#[test]
fn resource_exhaustion_recovers() {
    use common::manifold::root::until_hits;
    use dope_core::{
        driver::{
            route::table::conn::Capacity,
            settings::{Resource as _, claim::Needs},
        },
        io::Reclaimed,
    };
    use dope_manifold::{app::receive, network::listener::topology::Layout};

    let layout = Layout::<KeyTag<0>, receive::Borrowed>::new(Capacity::fixed::<1>());
    let config = layout
        .include_in(Needs::new())
        .expect("listener resources")
        .resolve::<Throughput>()
        .expect("listener settings");

    let mut finish = Completion::new();
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    let retained = Gate::new();
    let failures = Gate::new();
    let accepted = Gate::new();
    let app = Rc::new(trace::Trace::default());

    dope_test::scope::Driver::new(config).run(
        (),
        dope_test::scope::Run::new(|_, mut session| {
            let hash =
                dope_runtime::random::HashState::new(&session.driver(), listener::Domain::DEFAULT);
            let mut config = One::config();
            config.stream = StreamConfig::default();
            let listener_install = listener::Install::<
                KeyTag<0>,
                Bundle<Tcp, Identity, Throughput>,
                _,
            >::new(config, domain::Local::new(Identity));
            let listener_application = App {
                trace: app.clone(),
                gate: accepted.clone(),
                observe,
            };
            let listener_watch = listener::Watch::new();
            let listener_prepared = listener_install
                .prepare::<_, _, _>(hash, &mut session.driver())
                .expect("listener installation");
            let server = listener_prepared
                .build(listener_application, &listener_watch, &mut session.driver())
                .expect("listener installation");
            let addr = server.local_addr();
            let start = session.driver().driver_ref().clock().now().into();
            session
                .with_at_for(
                    &mut finish,
                    Host::new(Cancel {
                        listener: server,
                        at: CancelAt::Retain(Cell::new(None)),
                        trace: Rc::new(Trace::default()),
                        gate: retained.clone(),
                    }),
                    start,
                    Duration::from_secs(2),
                    |mut host| {
                        let mut peers = vec![Peer::at(addr).try_connect().expect("retained peer")];
                        host.drive_for(start, Duration::from_secs(1), until_hits(&retained, 1))
                            .expect("retain accepted slot")
                            .into_output();
                        peers.push(Peer::at(addr).try_connect().expect("waiting peer"));
                        host.drive_for(start, Duration::from_secs(1), until_hits(&failures, 1))
                            .expect("native resource failure")
                            .into_output();
                        assert_eq!(accepted.hits(), 0);
                        assert_eq!(failures.hits(), 1);
                        // Native slot installation follows accept, so each
                        // rejection closes that socket. Supply the next peer.
                        peers.push(Peer::at(addr).try_connect().expect("retry peer"));
                        let before = start
                            .try_add(Duration::from_millis(9))
                            .expect("before retry");
                        host.drive_for(before, Duration::from_secs(1), until_hits(&failures, 1))
                            .expect("cooldown fixed point")
                            .into_output();
                        assert_eq!(failures.hits(), 1, "no accept retry before deadline");
                        let due = start
                            .try_add(Duration::from_millis(10))
                            .expect("retry deadline");
                        host.drive_for(due, Duration::from_secs(1), until_hits(&failures, 2))
                            .expect("bounded resource retry")
                            .into_output();
                        assert_eq!(failures.hits(), 2);
                        {
                            let slot = host.inspect(
                                |host| host.manifold(),
                                |host| match &host.get_ref().at {
                                    CancelAt::Retain(slot) => slot.take(),
                                    _ => None,
                                },
                            );
                            assert!(slot.is_some(), "release the exact accepted slot");
                        }
                        peers.push(Peer::at(addr).try_connect().expect("recovery peer"));
                        let due = start
                            .try_add(Duration::from_millis(20))
                            .expect("recovery deadline");
                        host.drive_for(due, Duration::from_secs(1), until_hits(&accepted, 1))
                            .expect("same listener recovers")
                            .into_output();
                        assert_eq!(failures.hits(), 2);
                        assert_eq!(accepted.hits(), 1);
                    },
                )
                .expect("listener retirement");
        }),
        |event| {
                if let Reclaimed::AcceptRoute { cause, .. } = &event {
                    assert!(cause.is_resource());
                    failures.hit();
                }
                reports.push(event);
            },
        crate::common::scenario::case::checked,
    );

    assert_eq!(reports.events().expect("reclaimed events").len(), 2);
}

#[test]
fn ip_release_keeps_peers() {
    let trace = Rc::new(trace::Trace::default());
    let gate = Gate::new();
    let scenario_listener = Listener::new::<8>(Default::default()).per_ip(PerIp::fixed::<2>());
    let (scenario_application, scenario_wire) = (
        App {
            trace: trace.clone(),
            gate: gate.clone(),
            observe,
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
        let mut peers = case.addr().connect_n(2).expect("fill IP quota");
        reached(case.try_wait(&gate, 2), gate.hits(), 2);
        peers.truncate(1);
        reached(case.try_wait(&trace.closed, 1), trace.closed.hits(), 1);
        peers.push(
            Peer::at(case.addr())
                .try_connect()
                .expect("replace one peer"),
        );
        reached(case.try_wait(&gate, 3), gate.hits(), 3);
        peers.push(
            Peer::at(case.addr())
                .try_connect()
                .expect("excess peer socket"),
        );
        assert!(case.try_drive(Turns(64)).is_ok());
        assert_eq!(
            trace.accepted.get(),
            3,
            "the surviving peer still occupies quota"
        );
        peers.clear();
        reached(case.try_wait(&trace.closed, 3), trace.closed.hits(), 3);
        let mut peers = case
            .addr()
            .connect_n(2)
            .expect("reuse the retired IP entry");
        reached(case.try_wait(&gate, 5), gate.hits(), 5);
        assert_eq!(
            trace.accepted.get(),
            5,
            "last release retires the exact IP entry"
        );
        peers.clear();
        reached(case.try_wait(&trace.closed, 5), trace.closed.hits(), 5);
    },
        )
    }),
);
}

#[test]
fn admission_ignores_timing() {
    let trace = Rc::new(trace::Trace::default());
    let gate = Gate::new();
    let scenario_listener = Listener::new::<64>(Default::default());
    let (scenario_application, scenario_wire) = (
        App {
            trace: trace.clone(),
            gate: gate.clone(),
            observe,
        },
        Identity,
    );
    let scenario_runtime = scenario_listener
        .runtime::<KeyTag<0>, Bundle<Tcp, Identity, Throughput, Throughput, One>>()
        .expect("listener layout");
    scenario_runtime.run(
    <dope_core::driver::route::FrameworkTag<dope_core::driver::route::kind::Any> as dope_core::driver::route::Tag>::ROUTE,
    dope_test::scope::Run::new(|_, session| {
        scenario_listener.run::<KeyTag<0>, _, Bundle<Tcp, Identity, Throughput, Throughput, One>, _, _>(
            session, scenario_application, scenario_wire,
            |case| {
        let mut peers = (case.addr().connect_n(2)).expect("connect quota peers");
        reached(case.try_wait(&gate, 1), gate.hits(), 1);
        assert!(case.try_drive(Turns(64)).is_ok());
        assert_eq!(trace.accepted.get(), 1);
        peers.clear();
    },
        )
    }),
);
}

#[test]
fn wire_failure_releases_ip() {
    let failed = Gate::new();
    let accepted = Rc::new(Cell::new(0));
    let gate = Gate::new();
    let scenario_listener = Listener::new::<8>(Default::default()).per_ip(PerIp::fixed::<1>());
    let (scenario_application, scenario_wire) = (
        Opening {
            accepted: accepted.clone(),
            gate: gate.clone(),
            failed: failed.clone(),
        },
        Runtime(Cell::new(true)),
    );
    let scenario_runtime = scenario_listener
        .runtime::<KeyTag<0>, Bundle<Tcp, Wire, Throughput>>()
        .expect("listener layout");
    scenario_runtime.run(
    <dope_core::driver::route::FrameworkTag<dope_core::driver::route::kind::Any> as dope_core::driver::route::Tag>::ROUTE,
    dope_test::scope::Run::new(|_, session| {
        scenario_listener.run::<KeyTag<0>, _, Bundle<Tcp, Wire, Throughput>, _, _>(
            session, scenario_application, scenario_wire,
            |case| {
        {
            let addr = case.addr();
            let first =
                (Peer::at(addr).try_connect()).expect("connect first admission peer");
            reached(case.try_wait(&failed, 1), failed.hits(), 1);
            let second =
                (Peer::at(addr).try_connect()).expect("connect second admission peer");
            reached(case.try_wait(&gate, 1), gate.hits(), 1);
            assert!(matches!(first.peer_addr(), Ok(observed) if observed == addr));
            assert!(matches!(second.peer_addr(), Ok(observed) if observed == addr));
        }

        assert_eq!(accepted.get(), 1);
        assert_eq!(failed.hits(), 1);
    },
        )
    }),
);
}

#[test]
fn alloc_error_releases_ip() {
    let accepted = Rc::new(Cell::new(0));
    let gate = Gate::new();
    let failed = Gate::new();
    let closed = Gate::new();
    let causes = Rc::new(observe::Trace::new());
    let scenario_listener = Listener::new::<8>(Default::default()).per_ip(PerIp::fixed::<1>());
    let (scenario_application, scenario_wire) = (
        Allocation {
            reject: Cell::new(true),
            accepted: accepted.clone(),
            gate: gate.clone(),
            failed: failed.clone(),
            closed: closed.clone(),
            causes: Rc::clone(&causes),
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
        {
            let addr = case.addr();
            let first =
                (Peer::at(addr).try_connect()).expect("connect first admission peer");
            reached(case.try_wait(&failed, 1), failed.hits(), 1);
            let second =
                (Peer::at(addr).try_connect()).expect("connect second admission peer");
            reached(case.try_wait(&gate, 1), gate.hits(), 1);
            reached(case.try_wait(&closed, 1), closed.hits(), 1);
            assert!(matches!(first.peer_addr(), Ok(observed) if observed == addr));
            assert!(matches!(second.peer_addr(), Ok(observed) if observed == addr));
        }

        assert_eq!(accepted.get(), 1);
    },
        )
    }),
);
    assert_eq!(
        &*causes.values().expect("allocation error observations"),
        &[o3::alloc::Error::Overflow]
    );
}
