use dope_core::{Backend, dope_sys::io::socket::option::Source as _};
use dope_test::harness::peer::Error;
pub mod common;
use dope_test::turn::Reach as _;

use std::rc::Rc;

use common::{
    manifold::listener::terminal::{
        Ingress, Probe, Scoped,
        wire::{self, Event, Fault, Mode, Wire},
    },
    scenario::case::Listener,
};
use dope_manifold::{
    app::{env::Bundle, receive},
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_test::harness::{
    GUARD,
    peer::{Half, Peer},
    signals::{Gate, Progress as _},
};
use dope_test::turn;

#[test]
fn keeps_write_failure() {
    let rejected = Gate::new();
    let wire = wire::Probe::new(Mode::FailOnEof);
    let setup =
        Listener::<receive::Delivery<receive::Borrowed, false, true>>::new::<1>(Default::default());
    setup
        .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(
            Probe::<false> {
                wire: &wire,
                ingress: Ingress::Rejected(rejected.clone()),
            },
            Rc::clone(&wire),
            |case| {
                let peer = Peer::at(case.inspect().local_addr())
                    .try_connect()
                    .expect("peer");
                peer.write_all(b"reject").expect("write trigger");
                case.reach(&rejected, 1);
                assert_eq!(wire.retired.hits(), 0);
                Backend::reset::<Error>(peer).expect("reset rejected connection");
                case.reach(&wire.retired, 1);
            },
        )
        .expect("listener lifecycle");
}

#[test]
fn app_failure_wins() {
    fn check<const N: usize>(mode: Mode, request: &[u8]) {
        assert_eq!(
            exchange::<N>(Ingress::Fail, mode, request, b""),
            [
                Event::Chunk(request.to_vec()),
                Event::Close,
                Event::Application(receive::Failure::Contract),
                Event::Retired,
            ]
        );
    }
    check::<4>(Mode::FailOnEof, b"abort before eof observation");
    check::<1>(Mode::CleanOnData, b"clean terminal application failure");
}

fn exchange<const COUNT: usize>(
    ingress: Ingress,
    mode: wire::Mode,
    request: &[u8],
    reply: &[u8],
) -> Vec<Event> {
    let wire = wire::Probe::new(mode);
    let fin = matches!(mode, Mode::FailOnEof);
    Listener::<receive::Delivery<receive::Borrowed, false, true>>::new::<COUNT>(Default::default())
        .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(
            Probe::<false> {
                wire: &wire,
                ingress,
            },
            Rc::clone(&wire),
            |case| {
                Peer::at(case.inspect().local_addr()).with(
                    move |stream| {
                        if fin {
                            return Half::try_run(stream, request);
                        }
                        stream.write_all(request).map_err(Half::Write)?;
                        Peer::try_read_all(stream).map_err(Half::Read)
                    },
                    |peer| {
                        turn::TEST
                            .try_wait(case, &wire.close, 1)
                            .map_err(|cause| ("close", cause))?;
                        turn::TEST
                            .try_wait(case, &wire.retired, 1)
                            .map_err(|cause| ("retire", cause))?;
                        let received = peer
                            .finish()
                            .map(|io| io.map(|bytes| assert_eq!(bytes, reply)));
                        Ok::<_, (&str, turn::Run)>(received)
                    },
                )
            },
        )
        .expect("listener lifecycle")
        .expect("peer spawn")
        .expect("drive progress")
        .expect("peer finish")
        .expect("peer I/O");
    if fin {
        assert_eq!(wire.eof_count(), 0);
    }
    wire.events.take()
}

#[test]
fn keeps_accept_failure() {
    let wire = wire::Probe::new(Mode::CleanOnData);
    let cause = receive::Failure::ParseCapacity;
    let setup =
        Listener::<receive::Delivery<receive::Borrowed, false, true>>::new::<1>(Default::default());
    setup
        .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(
            Probe::<false> {
                wire: &wire,
                ingress: Ingress::AcceptFailure(cause),
            },
            Rc::clone(&wire),
            |case| {
                let peer = Peer::at(case.inspect().local_addr())
                    .try_read(GUARD)
                    .expect("peer");
                case.reach(&wire.retired, 1);
                assert!(Peer::try_read_all(&peer).expect("peer EOF").is_empty());
            },
        )
        .expect("listener lifecycle");
    assert_eq!(
        wire.events.take(),
        [Event::Close, Event::Application(cause), Event::Retired]
    );
}

#[test]
fn drains_scoped_tail() {
    let wire = wire::Probe::new(Mode::FailOnData { closing: false });
    let setup =
        Listener::<receive::Delivery<receive::Scoped, false, false>>::new::<4>(Default::default());
    setup
        .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(Scoped(&wire), Rc::clone(&wire), |case| {
            Peer::at(case.inspect().local_addr())
                .exchange(b"scoped terminal".to_vec(), |peer| {
                    case.reach(&wire.close, 1);
                    case.reach(&wire.retired, 1);
                    assert_eq!(peer.finish().expect("peer finish").expect("peer I/O"), b"!");
                })
                .expect("peer spawn");
        })
        .expect("listener lifecycle");
    let events = wire.events.take();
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

#[test]
fn rejects_terminal_send() {
    use common::{manifold::listener::terminal::Pressure, scenario::case::Failure};
    use dope_core::{
        Errno,
        dope_sys::io::reactor::{complete::flags::Flow, event::Reclaimed},
        driver::route::indices::SlotIndex,
    };
    use dope_manifold::network::conn::egress::NonEmpty;
    use o3::buffer::storage::Shared;
    use std::env::consts;

    if consts::OS != "linux" {
        return;
    }
    let wire = wire::Probe::new(Mode::FailOnData { closing: false });
    let released = Gate::new();
    let body = Shared::try_copy(b"unsent").expect("owned response");
    let setup =
        Listener::<receive::Delivery<receive::Borrowed, false, true>>::new::<1>(Default::default());
    let outcome = setup.run::<Bundle<Tcp, Wire, Pressure, Throughput>, _, _, _>(
        Probe::<false> {
            wire: &wire,
            ingress: Ingress::Saturate(
                Some(NonEmpty::try_new(body).expect("nonempty body")),
                released.clone(),
            ),
        },
        Rc::clone(&wire),
        |case| {
            let peer = Peer::at(case.inspect().local_addr())
                .try_connect()
                .expect("peer");
            peer.write_all(b"x").expect("trigger");
            case.reach(&wire.retired, 1);
            peer.nonblock(true);
            assert!(case.drain(&peer).is_empty());
        },
    );
    let Err(Failure::Reclaim(Ok(events))) = outcome else {
        panic!("idle receive reclamation: {outcome:?}");
    };
    assert!(matches!(
        events.as_slice(),
        [Reclaimed::RecvRoute {
            target,
            result: Err(Errno::CANCELED),
            flow: Flow::Last,
        }] if target.slot() == SlotIndex::MAX
    ));
    assert_eq!(released.hits(), 1);
    assert_eq!(
        wire.events.take(),
        [
            Event::Chunk(b"x".to_vec()),
            Event::Owned(Some(6)),
            Event::ControlPrepared,
            Event::Wire(Fault::Protocol, None, 0),
            Event::Close,
            Event::Retired,
        ]
    );
}
