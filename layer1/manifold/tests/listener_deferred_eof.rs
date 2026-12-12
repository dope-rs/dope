use dope_core::executor::session::PROPAGATE;
pub mod common;
use dope_test::fibers::Reach as _;

use std::{cell::Cell, net::Shutdown, rc::Rc, time::Duration};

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
    network::listener::{self, handler::Timing, topology::Layout},
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_runtime::random;
use dope_test::harness::Executor;
use dope_test::{
    harness::{
        GUARD,
        peer::{Half, Peer},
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
    let layout = Layout::<KeyTag<0>, receive::Delivery<receive::Borrowed, false, true>>::new(
        server.connections,
    );
    let config = Needs::from_tree(&layout)
        .expect("listener requirements")
        .resolve::<Throughput>()
        .expect("listener layout");

    let mut reports = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    Executor((), config)
        .try_run(&mut reports, |session, domains, seed| {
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
                .prepare::<_, _, _>(hash, session.driver(), common::route(seed))
                .expect("install listener");
            let listener = prepared
                .build(logic, &watch, session.driver(), domains)
                .expect("install listener");
            let addr = listener.local_addr();
            let result = PROPAGATE.run(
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
                                app.reach(&close, 1);
                                app.reach(&done, 1);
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
        })
        .expect("native lifecycle");

    reports.assert_empty();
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
    let mut setup =
        Listener::<receive::Delivery<receive::Borrowed, false, true>>::new::<1>(Default::default());
    setup.timing = Timing::Timeout(Duration::from_millis(100));
    setup
        .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(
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
            |case| {
                let peer = Peer::at(case.inspect().local_addr())
                    .try_connect()
                    .expect("connect peer");
                peer.write_all(b"x").expect("write request");
                peer.shutdown(Shutdown::Write).expect("peer half-close");
                peer.nonblock(true);
                let reply = case.drain(&peer);
                assert_eq!(reply, b"!");
                assert_eq!(
                    close.hits(),
                    0,
                    "EOF must precede gate release and close: {:?}",
                    events.take()
                );
                assert_eq!(done.hits(), 0, "EOF must precede retirement");
                peer_eof.hit();
                case.reach(&close, 1);
                case.reach(&done, 1);
            },
        )
        .expect("listener lifecycle");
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
    let mut setup =
        Listener::<receive::Delivery<receive::Borrowed, false, true>>::new::<1>(Default::default());
    setup.timing = Timing::Timeout(Duration::from_millis(100));
    setup
        .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(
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
            |case| {
                Peer::at(case.inspect().local_addr())
                    .with(
                        |stream| Half::try_run(stream, b"x"),
                        |peer| {
                            case.reach(&close, 1);
                            case.reach(&done, 1);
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
        .expect("listener lifecycle");
    wire.check();
    assert_eq!(wire.eof_count(), 1);
    assert_eq!(
        events.take(),
        [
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
    let mut setup =
        Listener::<receive::Delivery<receive::Borrowed, true, true>>::new::<4>(Default::default());
    setup.timing = Timing::Timeout(Duration::from_millis(100));
    setup
        .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(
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
            |case| {
                let peer = Peer::at(case.inspect().local_addr())
                    .try_read(GUARD)
                    .expect("connect peer");
                peer.write_all(b"close before eof observation")
                    .expect("write request");
                case.reach(&wire.chunk, 1);
                peer.shutdown(Shutdown::Write).expect("peer half-close");
                case.reach(&close, 1);
                case.reach(&done, 1);
                assert!(Peer::try_read_all(&peer).expect("peer response").is_empty());
            },
        )
        .expect("listener lifecycle");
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
