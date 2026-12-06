use dope_core::{Backend, dope_sys::io::socket::option::Source as _};
use dope_test::harness::peer::Error;
pub mod common;

use std::{cell::Cell, rc::Rc};

use common::{
    manifold::listener::terminal::{
        Ingress, Observation, Probe, Scoped,
        wire::{self, Event, Fault, Mode, Wire},
    },
    scenario::case::Listener,
};
use dope_manifold::{
    app::{env::Bundle, receive},
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_test::fibers;
use dope_test::harness::{
    GUARD,
    peer::{Half, Peer},
    signals::{Gate, Progress as _},
};

#[test]
fn keeps_write_failure() {
    use dope_manifold::network::{conn::egress, listener::conn::Failure};
    let rejected = Gate::new();
    let retired = Gate::new();
    let events = Rc::new(Cell::new(Vec::new()));
    let wire = Rc::new(wire::Probe::new(Rc::clone(&events), Mode::FailOnEof));
    let setup = Listener::<receive::Coupled>::new::<1>(Default::default());
    setup
        .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(
            Probe::<_> {
                close: Gate::new(),
                retired: retired.clone(),
                events: Rc::clone(&events),
                ingress: Ingress::Rejected(rejected.clone()),
                observe: |event: Observation<'_>| {
                    assert!(matches!(
                        event,
                        Observation::Failure(Some(Failure::Write(egress::Failure::Capacity(
                            egress::Reject::Header
                        ))))
                    ))
                },
            },
            Rc::clone(&wire),
            |case| {
                let peer = Peer::at(case.inspect().local_addr())
                    .try_connect()
                    .expect("peer");
                peer.write_all(b"reject").expect("write trigger");
                fibers::TEST
                    .try_wait(case, &rejected, 1)
                    .expect("drive progress");
                assert_eq!(retired.hits(), 0);
                Backend::reset::<Error>(peer).expect("reset rejected connection");
                fibers::TEST
                    .try_wait(case, &retired, 1)
                    .expect("drive progress");
            },
        )
        .expect("listener lifecycle");
}

#[test]
fn hard_abort_wins() {
    let close = Gate::new();
    let done = Gate::new();
    let events = Rc::new(Cell::new(Vec::new()));
    let wire = Rc::new(wire::Probe::new(Rc::clone(&events), Mode::FailOnEof));
    let setup = Listener::<receive::Coupled>::new::<4>(Default::default());
    setup
        .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(
            Probe::<_> {
                close: close.clone(),
                retired: done.clone(),
                events: Rc::clone(&events),
                ingress: Ingress::Fail,
                observe: Ingress::success,
            },
            Rc::clone(&wire),
            |case| {
                Peer::at(case.inspect().local_addr())
                    .with(
                        |stream| Half::try_run(stream, b"abort before eof observation"),
                        |peer| {
                            fibers::TEST
                                .try_wait(case, &close, 1)
                                .expect("drive progress");
                            fibers::TEST
                                .try_wait(case, &done, 1)
                                .expect("drive progress");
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
    assert_eq!(wire.eof_count(), 0);
    assert!(
        events.take().as_slice()
            == [
                Event::Chunk(b"abort before eof observation".to_vec()),
                Event::Close,
                Event::Application(receive::Failure::Contract),
                Event::Retired,
            ]
    );
}

fn exchange<const COUNT: usize>(
    ingress: Ingress,
    mode: wire::Mode,
    request: &[u8],
    reply: &[u8],
) -> Vec<Event> {
    let close = Gate::new();
    let retired = Gate::new();
    let wire = Rc::new(wire::Probe::new(Rc::default(), mode));
    Listener::<receive::Coupled>::new::<COUNT>(Default::default())
        .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(
            Probe::<_> {
                close: close.clone(),
                retired: retired.clone(),
                events: Rc::clone(&wire.events),
                ingress,
                observe: Ingress::success,
            },
            Rc::clone(&wire),
            |case| {
                Peer::at(case.inspect().local_addr()).exchange(request.to_vec(), |peer| {
                    fibers::TEST
                        .try_wait(case, &close, 1)
                        .map_err(|cause| ("close", cause))?;
                    fibers::TEST
                        .try_wait(case, &retired, 1)
                        .map_err(|cause| ("retire", cause))?;
                    let received = peer
                        .finish()
                        .map(|io| io.map(|bytes| assert_eq!(bytes, reply)));
                    Ok::<_, (&str, fibers::Run)>(received)
                })
            },
        )
        .expect("listener lifecycle")
        .expect("peer spawn")
        .expect("drive progress")
        .expect("peer finish")
        .expect("peer I/O");
    wire.check();
    wire.events.take()
}

#[test]
fn app_failure_wins() {
    let request = b"clean terminal application failure";
    assert_eq!(
        exchange::<1>(Ingress::Fail, Mode::CleanOnData, request, b""),
        [
            Event::Chunk(request.to_vec()),
            Event::Close,
            Event::Application(receive::Failure::Contract),
            Event::Retired,
        ]
    );
}

#[test]
fn keeps_accept_failure() {
    let done = Gate::new();
    let events = Rc::new(Cell::new(Vec::new()));
    let wire = Rc::new(wire::Probe::new(Rc::clone(&events), Mode::CleanOnData));
    let cause = receive::Failure::ParseCapacity;
    let setup = Listener::<receive::Coupled>::new::<1>(Default::default());
    setup
        .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(
            Probe::<_> {
                close: Gate::new(),
                retired: done.clone(),
                events: Rc::clone(&events),
                ingress: Ingress::AcceptFailure(cause),
                observe: Ingress::success,
            },
            Rc::clone(&wire),
            |case| {
                let peer = Peer::at(case.inspect().local_addr())
                    .try_read(GUARD)
                    .expect("peer");
                fibers::TEST
                    .try_wait(case, &done, 1)
                    .expect("drive progress");
                assert!(Peer::try_read_all(&peer).expect("peer EOF").is_empty());
            },
        )
        .expect("listener lifecycle");
    wire.check();
    assert!(events.take().as_slice() == [Event::Close, Event::Application(cause), Event::Retired,]);
}

#[test]
fn drains_scoped_tail() {
    let close = Gate::new();
    let done = Gate::new();
    let events = Rc::new(Cell::new(Vec::new()));
    let wire = Rc::new(wire::Probe::new(
        Rc::clone(&events),
        Mode::FailOnData { closing: false },
    ));
    let setup = Listener::<receive::Scoped>::new::<4>(Default::default());
    setup
        .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(
            Scoped {
                close: close.clone(),
                retired: done.clone(),
                events: Rc::clone(&events),
                observe: Ingress::success,
            },
            Rc::clone(&wire),
            |case| {
                Peer::at(case.inspect().local_addr())
                    .exchange(b"scoped terminal".to_vec(), |peer| {
                        fibers::TEST
                            .try_wait(case, &close, 1)
                            .expect("drive progress");
                        fibers::TEST
                            .try_wait(case, &done, 1)
                            .expect("drive progress");
                        assert_eq!(peer.finish().expect("peer finish").expect("peer I/O"), b"!");
                    })
                    .expect("peer spawn");
            },
        )
        .expect("listener lifecycle");
    wire.check();
    let events = events.take();
    let [
        Event::Chunk(first),
        Event::ControlPrepared,
        left,
        right,
        Event::Wire(Fault::Protocol, None, 0),
        Event::Close,
        Event::Retired,
    ] = events.as_slice()
    else {
        panic!("scoped terminal events: {events:?}");
    };
    assert_eq!(first, b"scoped terminal");
    assert!(
        matches!(
            (left, right),
            (Event::Chunk(tail), Event::ControlSent) | (Event::ControlSent, Event::Chunk(tail))
                if tail == first
        ),
        "scoped terminal events: {events:?}",
    );
}

#[test]
fn sends_control_first() {
    let request = b"application abort";
    for closing in [None, Some(Fault::Closing)] {
        let mode = Mode::FailOnData {
            closing: closing.is_some(),
        };
        assert_eq!(
            exchange::<4>(Ingress::Fail, mode, request, b"!"),
            [
                Event::Chunk(request.to_vec()),
                Event::ControlPrepared,
                Event::ControlSent,
                Event::Wire(Fault::Protocol, closing, 0),
                Event::Close,
                Event::Retired,
            ]
        );
    }
}

#[test]
fn abandons_stalled_control() {
    let request = b"stalled terminal control";
    assert_eq!(
        exchange::<4>(Ingress::Close, Mode::StallOnData, request, b""),
        [
            Event::Chunk(request.to_vec()),
            Event::Wire(Fault::Protocol, None, 0),
            Event::Close,
            Event::Retired,
        ]
    );
}
