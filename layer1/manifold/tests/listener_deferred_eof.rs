pub mod common;

use common::manifold::listener::reached;

use dope_test::fibers::Wait;

use std::{
    cell::Cell,
    marker::PhantomData,
    net::Shutdown,
    rc::Rc,
    time::{Duration, Instant},
};

use common::{
    manifold::listener::{
        Cancel, CancelAt, Trace,
        terminal::{
            Ingress, Probe, accepted,
            wire::{self, Event, Fault, Mode, Wire},
        },
        trace::One,
    },
    scenario::case::listener::Listener,
};
use dope_core::driver::{
    route::{FrameworkTag, KeyTag, Tag, kind},
    settings::claim::Needs,
};
use dope_manifold::{
    app::{Host, env::Bundle, receive},
    network::listener::{self, topology::Layout},
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_manifold::network::wire::domain;
use dope_runtime::executor::session::Completion;
use dope_test::{
    fibers,
    harness::{
        GUARD,
        observe::VecCellExt as _,
        peer::{self, Half, Peer},
        signals::{Gate, Progress as _},
    },
    reclaim::Reports,
};

#[test]
fn shutdown_keeps_close() {
    let mut finish = Completion::new();
    let close = Gate::new();
    let done = Gate::new();
    let cancel = Gate::new();
    let trace = Rc::new(Trace::default());
    let events = Rc::new(Cell::new(Vec::new()));
    let wire = Rc::new(wire::Probe::new(
        Rc::clone(&events),
        Mode::CleanOnEof { control: true },
    ));
    let server = One::config();
    let layout = Layout::<KeyTag<0>, receive::Coupled>::new(server.connections);
    let config = Needs::from_tree(&layout)
        .expect("listener requirements")
        .resolve::<Throughput>()
        .expect("listener layout");

    let mut reports = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    dope_test::scope::Driver::new(config).run(
        (),
        dope_test::scope::Run::new(|_, mut session| {
            let hash =
                dope_runtime::random::HashState::new(&session.driver(), listener::Domain::DEFAULT);
            let listener_install =
                listener::Install::<KeyTag<0>, Bundle<Tcp, Wire, Throughput>, _>::new(
                    server,
                    domain::Local::new(Rc::clone(&wire)),
                );
            let listener_application = Probe::<receive::Coupled, _> {
                close: close.clone(),
                retired: done.clone(),
                events: Rc::clone(&events),
                ingress: Ingress::Held,
                marker: PhantomData,
                observe: accepted,
            };
            let listener_watch = listener::Watch::new();
            let listener_prepared = listener_install
                .prepare::<_, _, _>(hash, &mut session.driver())
                .expect("install listener");
            let listener = listener_prepared
                .build(listener_application, &listener_watch, &mut session.driver())
                .expect("install listener");
            let addr = listener.local_addr();
            let result = session.with_quiesce(
                &mut finish,
                Host::new(Cancel {
                    listener,
                    at: CancelAt::Send,
                    trace: Rc::clone(&trace),
                    gate: cancel.clone(),
                }),
                Duration::from_secs(2),
                |mut app| {
                    Peer::at(addr)
                        .with(
                            |stream| Half::try_run(stream, b"x"),
                            |peer| {
                                reached(
                                    fibers::TEST.try_wait(&mut app, &close, 1),
                                    close.hits(),
                                    1,
                                );
                                reached(fibers::TEST.try_wait(&mut app, &done, 1), done.hits(), 1);
                                assert_eq!(
                                    peer.finish().expect("peer finish").expect("peer I/O"),
                                    b"!"
                                );
                            },
                        )
                        .expect("peer spawn");
                },
            );
            assert!(result.is_ok(), "finish clean control application");
        }),
        |event| reports.push(event),
        crate::common::scenario::case::checked,
    );

    assert!(
        reports.events().expect("reclaimed events").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
    assert_eq!(cancel.hits(), 1);
    wire.check();
    assert!(
        trace
            .send_shutdowns
            .take()
            .iter()
            .all(
                |(capacity, remaining)| *capacity == o3::depot::capacity::Count::new(1)
                    && *remaining >= 1
            )
    );
    assert_eq!(wire.eof_count(), 1);
    assert!(
        events.take().as_slice()
            == [
                Event::Chunk(b"x".to_vec()),
                Event::Eof,
                Event::ControlPrepared,
                Event::ControlSent,
                Event::Close,
                Event::Retired,
            ]
    );
}

#[test]
fn half_close_before_gate() {
    let close = Gate::new();
    let done = Gate::new();
    let peer_eof = Gate::new();
    let events = Rc::new(Cell::new(Vec::new()));
    let wire = Rc::new(wire::Probe::new(
        Rc::clone(&events),
        Mode::CleanOnEof { control: true },
    ));
    let scenario_listener = Listener::<receive::Coupled>::new::<1>(Default::default());
    let (scenario_application, scenario_wire) = (
        Probe::<receive::Coupled, _> {
            close: close.clone(),
            retired: done.clone(),
            events: Rc::clone(&events),
            ingress: Ingress::HalfClose(peer_eof.clone()),
            marker: PhantomData,
            observe: accepted,
        },
        Rc::clone(&wire),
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
        let peer = Peer::at(case.addr()).try_connect().expect("connect peer");
        peer.write_all(b"x").expect("write request");
        peer.shutdown(Shutdown::Write).expect("peer half-close");
        peer.nonblock(true);
        let started = Instant::now();
        let mut reply = Vec::new();
        let mut bytes = [0; 64];
        loop {
            assert!(
                started.elapsed() < GUARD,
                "peer did not observe EOF before gate release"
            );
            match peer.read(&mut bytes) {
                Ok(0) => break,
                Ok(count) => reply.extend_from_slice(&bytes[..count]),
                Err(error) => {
                    assert!(
                        matches!(error, peer::Error::Syscall(error)
                            if error.is_block() || error.is_intr()),
                        "read peer EOF: {error:?}"
                    );
                    case.try_drive(fibers::Yield::new())
                        .expect("drive peer EOF");
                }
            }
        }
        assert_eq!(reply, b"!");
        assert_eq!(close.hits(), 0, "EOF must precede gate release and close");
        assert_eq!(done.hits(), 0, "EOF must precede retirement");
        peer_eof.hit();
        reached(case.try_wait(&close, 1), close.hits(), 1);
        reached(case.try_wait(&done, 1), done.hits(), 1);
    },
        )
    }),
);
    wire.check();
    assert_eq!(wire.eof_count(), 1);
    assert_eq!(peer_eof.hits(), 1);
    assert!(
        events.take().as_slice()
            == [
                Event::Chunk(b"x".to_vec()),
                Event::Eof,
                Event::ControlPrepared,
                Event::ControlSent,
                Event::ShutdownRequested,
                Event::PeerEof,
                Event::Close,
                Event::Retired,
            ]
    );
}

#[test]
fn eof_waits_for_release() {
    let close = Gate::new();
    let done = Gate::new();
    let events = Rc::new(Cell::new(Vec::new()));
    let wire = Rc::new(wire::Probe::new(
        Rc::clone(&events),
        Mode::CleanOnEof { control: false },
    ));
    let scenario_listener = Listener::<receive::Coupled>::new::<1>(Default::default());
    let (scenario_application, scenario_wire) = (
        Probe::<receive::Coupled, _> {
            close: close.clone(),
            retired: done.clone(),
            events: Rc::clone(&events),
            ingress: Ingress::Hold,
            marker: PhantomData,
            observe: accepted,
        },
        Rc::clone(&wire),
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
        Peer::at(case.addr())
            .with(
                |stream| Half::try_run(stream, b"x"),
                |peer| {
                    reached(case.try_wait(&close, 1), close.hits(), 1);
                    reached(case.try_wait(&done, 1), done.hits(), 1);
                    assert!(
                        peer.finish()
                            .expect("peer finish")
                            .expect("peer I/O")
                            .is_empty()
                    );
                },
            )
            .expect("peer spawn");
    },
        )
    }),
);
    wire.check();
    assert_eq!(wire.eof_count(), 1);
    assert!(
        events.take().as_slice()
            == [
                Event::Chunk(b"x".to_vec()),
                Event::Eof,
                Event::Timeout,
                Event::Close,
                Event::Retired,
            ]
    );
}

#[test]
fn publishes_eof() {
    let close = Gate::new();
    let done = Gate::new();
    let events = Rc::new(Cell::new(Vec::new()));
    let wire = Rc::new(wire::Probe::new(Rc::clone(&events), Mode::FailOnEof));
    let scenario_listener = Listener::<receive::Gated>::new::<4>(Default::default());
    let (scenario_application, scenario_wire) = (
        Probe::<receive::Gated, _> {
            close: close.clone(),
            retired: done.clone(),
            events: Rc::clone(&events),
            ingress: Ingress::Armed(Rc::clone(&wire)),
            marker: PhantomData,
            observe: accepted,
        },
        Rc::clone(&wire),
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
        let peer = Peer::at(case.addr()).try_read(GUARD).expect("connect peer");
        peer.write_all(b"close before eof observation")
            .expect("write request");
        assert_eq!(
            case.try_wait(&wire.chunk, 1).expect("chunk wait"),
            Wait::Reached,
            "chunk event count: {}",
            events.len()
        );
        peer.shutdown(Shutdown::Write).expect("peer half-close");
        assert_eq!(
            case.try_wait(&close, 1).expect("close wait"),
            Wait::Reached,
            "close event count: {}",
            events.len()
        );
        assert_eq!(
            case.try_wait(&done, 1).expect("retired wait"),
            Wait::Reached,
            "retired event count: {}",
            events.len()
        );
        assert!(Peer::try_read_all(&peer).expect("peer response").is_empty());
    },
        )
    }),
);
    wire.check();
    assert_eq!(wire.eof_count(), 1);
    assert!(
        events.take().as_slice()
            == [
                Event::Chunk(b"close before eof observation".to_vec()),
                Event::Timeout,
                Event::Wire(Fault::Truncated, None, 0),
                Event::Close,
                Event::Retired,
            ]
    );
}
