use dope_core::executor::{Build as _, session::Session};
pub mod common;

use common::manifold::listener::reached;

use dope_test::fibers::Wait;

use std::{
    cell::Cell,
    net::Shutdown,
    rc::Rc,
    time::{Duration, Instant},
};

use common::{
    manifold::listener::{
        Cancel, CancelAt, Trace,
        terminal::{
            Ingress, Observation, Probe,
            wire::{self, Event, Fault, Mode, Wire},
        },
        trace::One,
    },
    scenario::case::Listener,
};
use dope_core::driver::{
    route::{FrameworkTag, KeyTag, Tag, kind},
    settings::claim::Needs,
};
use dope_manifold::network::wire::domain;
use dope_manifold::{
    app::{env::Bundle, receive},
    network::listener::{self, topology::Layout},
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_runtime::random;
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
    ().run(
        config,
        (),
        (),
        &mut reports,
        |(), _, session| {
            let hash = random::HashState::new(session.driver(), listener::Domain::DEFAULT);
            let install = listener::Install::<KeyTag<0>, Bundle<Tcp, Wire, Throughput>, _>::new(
                server,
                domain::Local::new(Rc::clone(&wire)),
            );
            let logic = Probe::<_> {
                close: close.clone(),
                retired: done.clone(),
                events: Rc::clone(&events),
                ingress: Ingress::Held,
                observe: |event: Observation<'_>| {
                    assert!(matches!(event, Observation::Deadline(Ok(()))))
                },
            };
            let watch = listener::Watch::new();
            let prepared = install
                .prepare::<_, _, _>(hash, session.driver())
                .expect("install listener");
            let listener = prepared
                .build(logic, &watch, session.driver())
                .expect("install listener");
            let addr = listener.local_addr();
            let result = Session::run_for(
                session,
                Cancel {
                    listener,
                    at: CancelAt::Send,
                    trace: Rc::clone(&trace),
                    gate: cancel.clone(),
                },
                Duration::from_secs(2),
                |app| {
                    Peer::at(addr)
                        .with(
                            |stream| Half::try_run(stream, b"x"),
                            |peer| {
                                reached(fibers::TEST.try_wait(app, &close, 1), close.hits(), 1);
                                reached(fibers::TEST.try_wait(app, &done, 1), done.hits(), 1);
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
        },
        |native| native.expect("native lifecycle"),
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
    let setup = Listener::<receive::Coupled>::new::<1>(Default::default());
    let (logic, wiring) = (
        Probe::<_> {
            close: close.clone(),
            retired: done.clone(),
            events: Rc::clone(&events),
            ingress: Ingress::HalfClose(peer_eof.clone()),
            observe: |event: Observation<'_>| {
                assert!(matches!(event, Observation::Deadline(Ok(()))))
            },
        },
        Rc::clone(&wire),
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Wire, Throughput>, _, _>(
                logic,
                wiring,
                |case| {
                    let peer = Peer::at(case.inspect().local_addr())
                        .try_connect()
                        .expect("connect peer");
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
                                case.drive(fibers::Yield::new()).expect("drive peer EOF");
                            }
                        }
                    }
                    assert_eq!(reply, b"!");
                    assert_eq!(close.hits(), 0, "EOF must precede gate release and close");
                    assert_eq!(done.hits(), 0, "EOF must precede retirement");
                    peer_eof.hit();
                    reached(fibers::TEST.try_wait(case, &close, 1), close.hits(), 1);
                    reached(fibers::TEST.try_wait(case, &done, 1), done.hits(), 1);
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
    let setup = Listener::<receive::Coupled>::new::<1>(Default::default());
    let (logic, wiring) = (
        Probe::<_> {
            close: close.clone(),
            retired: done.clone(),
            events: Rc::clone(&events),
            ingress: Ingress::Hold,
            observe: |event: Observation<'_>| {
                assert!(matches!(event, Observation::Deadline(Ok(()))))
            },
        },
        Rc::clone(&wire),
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Wire, Throughput>, _, _>(
                logic,
                wiring,
                |case| {
                    Peer::at(case.inspect().local_addr())
                        .with(
                            |stream| Half::try_run(stream, b"x"),
                            |peer| {
                                reached(fibers::TEST.try_wait(case, &close, 1), close.hits(), 1);
                                reached(fibers::TEST.try_wait(case, &done, 1), done.hits(), 1);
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
    let setup = Listener::<receive::Coupled<true>>::new::<4>(Default::default());
    let (logic, wiring) = (
        Probe::<_, true> {
            close: close.clone(),
            retired: done.clone(),
            events: Rc::clone(&events),
            ingress: Ingress::Armed(Rc::clone(&wire)),
            observe: |event: Observation<'_>| {
                assert!(matches!(event, Observation::Deadline(Ok(()))))
            },
        },
        Rc::clone(&wire),
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Wire, Throughput>, _, _>(
                logic,
                wiring,
                |case| {
                    let peer = Peer::at(case.inspect().local_addr())
                        .try_read(GUARD)
                        .expect("connect peer");
                    peer.write_all(b"close before eof observation")
                        .expect("write request");
                    assert_eq!(
                        fibers::TEST
                            .try_wait(case, &wire.chunk, 1)
                            .expect("chunk wait"),
                        Wait::Reached,
                        "chunk event count: {}",
                        events.len()
                    );
                    peer.shutdown(Shutdown::Write).expect("peer half-close");
                    assert_eq!(
                        fibers::TEST.try_wait(case, &close, 1).expect("close wait"),
                        Wait::Reached,
                        "close event count: {}",
                        events.len()
                    );
                    assert_eq!(
                        fibers::TEST.try_wait(case, &done, 1).expect("retired wait"),
                        Wait::Reached,
                        "retired event count: {}",
                        events.len()
                    );
                    assert!(Peer::try_read_all(&peer).expect("peer response").is_empty());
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
