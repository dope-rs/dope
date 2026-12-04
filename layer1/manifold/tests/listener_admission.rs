use {
    common::{
        manifold::listener::{
            Cancel, CancelAt, Exhaustion, Trace,
            probes::{Allocation, Opening, Runtime, Wire},
            trace::{self, Active, App, Connect, One, Turns},
        },
        scenario::case::Listener,
    },
    dope_core::{
        dope_sys::io::reactor::{complete::flags::Flow, event::Reclaimed},
        driver::route::{FrameworkTag, KeyTag, Tag, kind},
        executor::{Build as _, session::Session},
        io::socket::option,
    },
    dope_manifold::{
        app::env::{Bundle, quota::PerIp},
        network::{listener, wire::Identity},
        timing::Throughput,
    },
    dope_net::tcp::{StreamConfig, Tcp},
    dope_runtime::random,
    dope_test::{
        fibers,
        harness::{
            observe,
            peer::Peer,
            signals::{Gate, Progress as _},
        },
        reclaim::Reports,
    },
    o3::{alloc::Error, depot::capacity::Count},
    std::{cell::Cell, env::consts, rc::Rc, time::Duration},
};

pub mod common;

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
    let setup = Listener::new::<8>(Default::default()).per_ip(PerIp::UNLIMITED);
    let (logic, wire) = (
        Active {
            hits: Rc::clone(&hits),
            gate: gate.clone(),
        },
        Identity,
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Identity, Throughput>, _, _>(
                logic,
                wire,
                |case| {
                    let peer = (Peer::at(case.inspect().local_addr()).try_connect())
                        .expect("connect acceptance peer");
                    fibers::TEST
                        .try_wait(case, &gate, 1)
                        .expect("drive progress");
                    assert_eq!(hits.get(), 1);
                    assert!(
                        matches!(peer.peer_addr(), Ok(addr) if addr == case.inspect().local_addr())
                    );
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
            App {
                trace: trace.clone(),
                gate: gate.clone(),
                observe,
            },
            Identity,
        );
        {
            let reports = setup.try_run::<Bundle<Tcp, Identity, Throughput>, _, _>(
                logic,
                wire,
                |case| {
                    let peer = (Peer::at(case.inspect().local_addr()).try_connect())
                        .expect("connect acceptance peer");
                    fibers::TEST.try_wait(case, &gate, 1).expect("drive progress");

                    assert_eq!(trace.accepted.get(), 1, "accept must fire exactly once");
                    assert!(
                        matches!(peer.peer_addr(), Ok(addr) if addr == case.inspect().local_addr())
                    );
                },
                |native| native.expect("native lifecycle").expect("application lifecycle"),
            )
                .expect("listener layout");
            assert!(
                reports.events().expect("reclaimed events").is_empty(),
                "{reports:?}"
            );
        }
    }
}

#[test]
#[ignore = "requires native asynchronous tuning"]
fn shutdown_cancels_tuning() {
    use std::net::TcpStream;

    assert_eq!(consts::OS, "linux");
    let app = Rc::new(trace::Trace::default());
    let disp = Rc::new(Trace::default());
    let tuning = Gate::new();
    let config = One::driver();
    let config = config.expect("resolve listener cancellation driver settings");

    let mut reports = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    ().run(
        config,
        (),
        (),
        &mut reports,
        |(), _, sess| {
            let hash = random::HashState::new(sess.driver(), listener::Domain::DEFAULT);

            let install = listener::Install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>::new(
                One::config(),
                Identity,
            );
            let logic = App {
                trace: Rc::clone(&app),
                gate: Gate::new(),
                observe,
            };
            let watch = listener::Watch::new();
            let prepared = install
                .prepare::<_, _, _>(hash, sess.driver())
                .expect("open cancellation listener");
            let server = prepared
                .build(logic, &watch, sess.driver())
                .expect("open cancellation listener");
            let addr = server.local_addr();
            let result = Session::run_for(
                sess,
                Cancel {
                    listener: server,
                    at: CancelAt::Tuning,
                    trace: Rc::clone(&disp),
                    gate: tuning.clone(),
                },
                Duration::from_secs(2),
                |mut host| {
                    let peer = (TcpStream::connect(addr)).expect("connect cancellation peer");
                    fibers::TEST
                        .try_wait(&mut host, &tuning, 1)
                        .expect("drive progress");
                    assert!(matches!(peer.peer_addr(), Ok(observed) if observed == addr));
                },
            );
            assert!(result.is_ok(), "run cancellation test application");
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(
        reports.events().expect("reclaimed events").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );

    assert_eq!(disp.accepts(), 1);
    assert_eq!(disp.tunings(), 1);
    assert!((disp.tuned()) == (Some(Count::EMPTY)));
    assert_eq!(app.accepted.get(), 0);
}

#[test]
fn recovers_exhaustion() {
    use common::manifold::root::Until;
    use dope_core::driver::{
        route::table::conn::Capacity,
        settings::{Resource as _, claim::Needs},
    };
    use dope_manifold::{app::receive, network::listener::topology::Layout};

    let layout = Layout::<KeyTag<0>, receive::Borrowed>::new(Capacity::fixed::<1>());
    let config = layout
        .include_in(Needs::new())
        .expect("listener resources")
        .resolve::<Throughput>()
        .expect("listener settings");

    let reports = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    let retained = Gate::new();
    let failures = Gate::new();
    let accepted = Gate::new();
    let app = Rc::new(trace::Trace::default());

    let mut report = Exhaustion {
        reports,
        failures: &failures,
    };
    ().run(
        config,
        (),
        (),
        &mut report,
        |(), _, session| {
            let hash = random::HashState::new(session.driver(), listener::Domain::DEFAULT);
            let mut config = One::config();
            config.stream = StreamConfig::default();
            let install = listener::Install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>::new(
                config, Identity,
            );
            let logic = App {
                trace: app.clone(),
                gate: accepted.clone(),
                observe,
            };
            let watch = listener::Watch::new();
            let prepared = install
                .prepare::<_, _, _>(hash, session.driver())
                .expect("listener installation");
            let server = prepared
                .build(logic, &watch, session.driver())
                .expect("listener installation");
            let addr = server.local_addr();
            let start = session.driver().driver_ref().clock().now().into();
            Session::run_at(
                session,
                Cancel {
                    listener: server,
                    at: CancelAt::Retain(Cell::new(None)),
                    trace: Rc::new(Trace::default()),
                    gate: retained.clone(),
                },
                start,
                Duration::from_secs(2),
                |host| {
                    let mut peers = vec![Peer::at(addr).try_connect().expect("retained peer")];
                    host.drive_on(
                        (start, Duration::from_secs(1)),
                        Until(|| retained.hits() >= 1),
                    )
                    .expect("retain accepted slot");
                    peers.push(Peer::at(addr).try_connect().expect("waiting peer"));
                    host.drive_on(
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
                    host.drive_on(
                        (before, Duration::from_secs(1)),
                        Until(|| failures.hits() >= 1),
                    )
                    .expect("cooldown fixed point");
                    assert_eq!(failures.hits(), 1, "no accept retry before deadline");
                    let due = start
                        .try_add(Duration::from_millis(10))
                        .expect("retry deadline");
                    host.drive_on(
                        (due, Duration::from_secs(1)),
                        Until(|| failures.hits() >= 2),
                    )
                    .expect("bounded resource retry");
                    assert_eq!(failures.hits(), 2);
                    {
                        let slot = match &host.inspect().get_ref().at {
                            CancelAt::Retain(slot) => slot.take(),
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
                    host.drive_on(
                        (due, Duration::from_secs(1)),
                        Until(|| accepted.hits() >= 1),
                    )
                    .expect("same listener recovers");
                    assert_eq!(failures.hits(), 2);
                    assert_eq!(accepted.hits(), 1);
                },
            )
            .expect("listener retirement");
        },
        |native| native.expect("native lifecycle"),
    );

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
fn ip_release_keeps_peers() {
    let trace = Rc::new(trace::Trace::default());
    let gate = Gate::new();
    let setup = Listener::new::<8>(Default::default()).per_ip(PerIp::fixed::<2>());
    let (logic, wire) = (
        App {
            trace: trace.clone(),
            gate: gate.clone(),
            observe,
        },
        Identity,
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Identity, Throughput>, _, _>(
                logic,
                wire,
                |case| {
                    let mut peers = case
                        .inspect()
                        .local_addr()
                        .connect_n(2)
                        .expect("fill IP quota");
                    fibers::TEST
                        .try_wait(case, &gate, 2)
                        .expect("drive progress");
                    peers.truncate(1);
                    fibers::TEST
                        .try_wait(case, &trace.closed, 1)
                        .expect("drive progress");
                    peers.push(
                        Peer::at(case.inspect().local_addr())
                            .try_connect()
                            .expect("replace one peer"),
                    );
                    fibers::TEST
                        .try_wait(case, &gate, 3)
                        .expect("drive progress");
                    peers.push(
                        Peer::at(case.inspect().local_addr())
                            .try_connect()
                            .expect("excess peer socket"),
                    );
                    assert!(case.drive(Turns(64)).is_ok());
                    assert_eq!(
                        trace.accepted.get(),
                        3,
                        "the surviving peer still occupies quota"
                    );
                    peers.clear();
                    fibers::TEST
                        .try_wait(case, &trace.closed, 3)
                        .expect("drive progress");
                    let mut peers = case
                        .inspect()
                        .local_addr()
                        .connect_n(2)
                        .expect("reuse the retired IP entry");
                    fibers::TEST
                        .try_wait(case, &gate, 5)
                        .expect("drive progress");
                    assert_eq!(
                        trace.accepted.get(),
                        5,
                        "last release retires the exact IP entry"
                    );
                    peers.clear();
                    fibers::TEST
                        .try_wait(case, &trace.closed, 5)
                        .expect("drive progress");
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
fn admission_ignores_timing() {
    let trace = Rc::new(trace::Trace::default());
    let gate = Gate::new();
    let setup = Listener::new::<64>(Default::default());
    let (logic, wire) = (
        App {
            trace: trace.clone(),
            gate: gate.clone(),
            observe,
        },
        Identity,
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Identity, Throughput, Throughput, One>, _, _>(
                logic,
                wire,
                |case| {
                    let mut peers =
                        (case.inspect().local_addr().connect_n(2)).expect("connect quota peers");
                    fibers::TEST
                        .try_wait(case, &gate, 1)
                        .expect("drive progress");
                    assert!(case.drive(Turns(64)).is_ok());
                    assert_eq!(trace.accepted.get(), 1);
                    peers.clear();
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
fn wire_failure_releases_ip() {
    let failed = Gate::new();
    let accepted = Rc::new(Cell::new(0));
    let gate = Gate::new();
    let setup = Listener::new::<8>(Default::default()).per_ip(PerIp::fixed::<1>());
    let (logic, wire) = (
        Opening {
            accepted: accepted.clone(),
            gate: gate.clone(),
            failed: failed.clone(),
        },
        Runtime(Cell::new(true)),
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Wire, Throughput>, _, _>(
                logic,
                wire,
                |case| {
                    {
                        let addr = case.inspect().local_addr();
                        let first =
                            (Peer::at(addr).try_connect()).expect("connect first admission peer");
                        fibers::TEST
                            .try_wait(case, &failed, 1)
                            .expect("drive progress");
                        let second =
                            (Peer::at(addr).try_connect()).expect("connect second admission peer");
                        fibers::TEST
                            .try_wait(case, &gate, 1)
                            .expect("drive progress");
                        assert!(matches!(first.peer_addr(), Ok(observed) if observed == addr));
                        assert!(matches!(second.peer_addr(), Ok(observed) if observed == addr));
                    }

                    assert_eq!(accepted.get(), 1);
                    assert_eq!(failed.hits(), 1);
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
fn alloc_error_releases_ip() {
    let accepted = Rc::new(Cell::new(0));
    let gate = Gate::new();
    let failed = Gate::new();
    let closed = Gate::new();
    let causes = Rc::new(observe::Trace::new());
    let setup = Listener::new::<8>(Default::default()).per_ip(PerIp::fixed::<1>());
    let (logic, wire) = (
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
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Identity, Throughput>, _, _>(
                logic,
                wire,
                |case| {
                    {
                        let addr = case.inspect().local_addr();
                        let first =
                            (Peer::at(addr).try_connect()).expect("connect first admission peer");
                        fibers::TEST
                            .try_wait(case, &failed, 1)
                            .expect("drive progress");
                        let second =
                            (Peer::at(addr).try_connect()).expect("connect second admission peer");
                        fibers::TEST
                            .try_wait(case, &gate, 1)
                            .expect("drive progress");
                        fibers::TEST
                            .try_wait(case, &closed, 1)
                            .expect("drive progress");
                        assert!(matches!(first.peer_addr(), Ok(observed) if observed == addr));
                        assert!(matches!(second.peer_addr(), Ok(observed) if observed == addr));
                    }

                    assert_eq!(accepted.get(), 1);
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
    assert_eq!(
        &*causes.values().expect("allocation error observations"),
        &[Error::Overflow]
    );
}
