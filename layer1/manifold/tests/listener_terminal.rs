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
    let (logic, wiring) = (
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
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Wire, Throughput>, _, _>(
                logic,
                wiring,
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
fn hard_abort_wins() {
    let close = Gate::new();
    let done = Gate::new();
    let events = Rc::new(Cell::new(Vec::new()));
    let wire = Rc::new(wire::Probe::new(Rc::clone(&events), Mode::FailOnEof));
    let setup = Listener::<receive::Coupled>::new::<4>(Default::default());
    let (logic, wiring) = (
        Probe::<_> {
            close: close.clone(),
            retired: done.clone(),
            events: Rc::clone(&events),
            ingress: Ingress::Fail,
            observe: |event: Observation<'_>| {
                assert!(matches!(
                    event,
                    Observation::Deadline(Ok(()))
                        | Observation::Write(Ok(()))
                        | Observation::Owned(Ok(()))
                        | Observation::Replay
                ))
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

#[test]
fn app_failure_wins() {
    let close = Gate::new();
    let done = Gate::new();
    let events = Rc::new(Cell::new(Vec::new()));
    let wire = Rc::new(wire::Probe::new(Rc::clone(&events), Mode::CleanOnData));
    let setup = Listener::<receive::Coupled>::new::<1>(Default::default());
    let (logic, wiring) = (
        Probe::<_> {
            close: close.clone(),
            retired: done.clone(),
            events: Rc::clone(&events),
            ingress: Ingress::Fail,
            observe: |event: Observation<'_>| {
                assert!(matches!(
                    event,
                    Observation::Deadline(Ok(()))
                        | Observation::Write(Ok(()))
                        | Observation::Owned(Ok(()))
                        | Observation::Replay
                ))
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
                        .exchange(b"clean terminal application failure".to_vec(), |peer| {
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
                        })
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
    assert!(
        events.take().as_slice()
            == [
                Event::Chunk(b"clean terminal application failure".to_vec()),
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
    let (logic, wiring) = (
        Probe::<_> {
            close: Gate::new(),
            retired: done.clone(),
            events: Rc::clone(&events),
            ingress: Ingress::AcceptFailure(cause),
            observe: |event: Observation<'_>| {
                assert!(matches!(
                    event,
                    Observation::Deadline(Ok(()))
                        | Observation::Write(Ok(()))
                        | Observation::Owned(Ok(()))
                        | Observation::Replay
                ))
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
                        .expect("peer");
                    fibers::TEST
                        .try_wait(case, &done, 1)
                        .expect("drive progress");
                    assert!(Peer::try_read_all(&peer).expect("peer EOF").is_empty());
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
    let (logic, wiring) = (
        Scoped {
            close: close.clone(),
            retired: done.clone(),
            events: Rc::clone(&events),
            observe: |event: Observation<'_>| {
                assert!(matches!(
                    event,
                    Observation::Deadline(Ok(()))
                        | Observation::Write(Ok(()))
                        | Observation::Owned(Ok(()))
                        | Observation::Replay
                ))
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
                        .exchange(b"scoped terminal".to_vec(), |peer| {
                            fibers::TEST
                                .try_wait(case, &close, 1)
                                .expect("drive progress");
                            fibers::TEST
                                .try_wait(case, &done, 1)
                                .expect("drive progress");
                            assert_eq!(
                                peer.finish().expect("peer finish").expect("peer I/O"),
                                b"!"
                            );
                        })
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
    for closing in [None, Some(Fault::Closing)] {
        let close = Gate::new();
        let done = Gate::new();
        let events = Rc::new(Cell::new(Vec::new()));
        let wire = Rc::new(wire::Probe::new(
            Rc::clone(&events),
            Mode::FailOnData {
                closing: closing.is_some(),
            },
        ));
        let setup = Listener::<receive::Coupled>::new::<4>(Default::default());
        let (logic, wiring) = (
            Probe::<_> {
                close: close.clone(),
                retired: done.clone(),
                events: Rc::clone(&events),
                ingress: Ingress::Fail,
                observe: |event: Observation<'_>| {
                    assert!(matches!(
                        event,
                        Observation::Deadline(Ok(()))
                            | Observation::Write(Ok(()))
                            | Observation::Owned(Ok(()))
                            | Observation::Replay
                    ))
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
                            .exchange(b"application abort".to_vec(), |peer| {
                                fibers::TEST
                                    .try_wait(case, &close, 1)
                                    .expect("drive progress");
                                fibers::TEST
                                    .try_wait(case, &done, 1)
                                    .expect("drive progress");
                                assert_eq!(
                                    peer.finish().expect("peer finish").expect("peer I/O"),
                                    b"!"
                                );
                            })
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
        assert!(
            events.take().as_slice()
                == [
                    Event::Chunk(b"application abort".to_vec()),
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
    let close = Gate::new();
    let done = Gate::new();
    let events = Rc::new(Cell::new(Vec::new()));
    let wire = Rc::new(wire::Probe::new(Rc::clone(&events), Mode::StallOnData));
    let setup = Listener::<receive::Coupled>::new::<4>(Default::default());
    let (logic, wiring) = (
        Probe::<_> {
            close: close.clone(),
            retired: done.clone(),
            events: Rc::clone(&events),
            ingress: Ingress::Close,
            observe: |event: Observation<'_>| {
                assert!(matches!(
                    event,
                    Observation::Deadline(Ok(()))
                        | Observation::Write(Ok(()))
                        | Observation::Owned(Ok(()))
                        | Observation::Replay
                ))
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
                        .exchange(b"stalled terminal control".to_vec(), |peer| {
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
                        })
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
    assert!(
        events.take().as_slice()
            == [
                Event::Chunk(b"stalled terminal control".to_vec()),
                Event::Wire(Fault::Protocol, None, 0),
                Event::Close,
                Event::Retired,
            ]
    );
}
