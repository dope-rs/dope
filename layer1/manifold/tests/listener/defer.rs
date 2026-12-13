use dope_core::executor::session::PROPAGATE;
use dope_test::turn::Reach as _;

use std::{net::Shutdown, rc::Rc, time::Duration};

use crate::common::{
    manifold::listener::{
        CancelAt,
        terminal::{
            Ingress, Probe,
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
    network::listener::{self, handler::Timing, topology},
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_runtime::random;
use dope_test::harness::Executor;
use dope_test::harness::{
    GUARD,
    peer::{Half, Peer},
    signals::{LocalGate, Progress as _},
};

#[test]
fn shutdown_keeps_close() {
    let mut sent = None;
    let wire = wire::Probe::new(Mode::CleanOnEof { control: true });
    let server = One::config();
    let capacity = server.connections.nonzero().get();
    let layout =
        topology::Layout::<KeyTag<0>, receive::Delivery<receive::Borrowed, false, true>>::new(
            server.connections,
        );
    let config = Needs::from_tree(&layout)
        .expect("listener requirements")
        .resolve::<Throughput>()
        .expect("listener layout");

    Executor::audit(
        config,
        [<FrameworkTag<kind::Any> as Tag>::ROUTE],
        |session, domains, seed| {
            let hash = random::HashState::new(session.driver(), listener::Domain::DEFAULT);
            let install = topology::Install::<KeyTag<0>, Bundle<Tcp, Wire, Throughput>, _>::new(
                server,
                domain::Local::new(Rc::clone(&wire)),
            );
            let logic = Probe::<false> {
                wire: &wire,
                ingress: Ingress::Held,
            };
            let watch = listener::Watch::new();
            let prepared = install
                .prepare::<_, _, _>(hash, session.driver(), crate::common::route(seed))
                .expect("install listener");
            let listener = prepared
                .build(logic, &watch, session.driver(), domains)
                .expect("install listener");
            let addr = listener.local_addr();
            let result = PROPAGATE.run(
                session,
                CancelAt::Send(&mut sent).install(listener),
                Duration::from_secs(2),
                |app| {
                    Peer::at(addr)
                        .with(
                            |stream| Half::try_run(stream, b"x"),
                            |peer| {
                                app.reach(&wire.close, 1);
                                app.reach(&wire.retired, 1);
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
    );

    assert!(sent.is_some_and(|remaining| remaining >= capacity));
    assert_eq!(wire.eof_count(), 1);
    assert_eq!(
        wire.events.take(),
        [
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
fn deferred_eof() {
    let ack = LocalGate::new();
    for release in [Some(ack.handle()), None] {
        let wire = wire::Probe::new(Mode::CleanOnEof {
            control: release.is_some(),
        });
        let mut setup = Listener::<receive::Delivery<receive::Borrowed, false, true>>::new::<1>(
            Default::default(),
        );
        setup.timing = Timing::Timeout(Duration::from_millis(100));
        setup
            .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(
                Probe::<false> {
                    wire: &wire,
                    ingress: release.map_or(Ingress::Hold, Ingress::HalfClose),
                },
                Rc::clone(&wire),
                |case| {
                    let peer = Peer::at(case.inspect().local_addr());
                    if let Some(gate) = release {
                        let peer = peer.try_connect().expect("connect peer");
                        peer.write_all(b"x").expect("write request");
                        peer.shutdown(Shutdown::Write).expect("peer half-close");
                        peer.nonblock(true);
                        assert_eq!(case.drain(&peer), b"!");
                        assert_eq!((wire.close.hits(), wire.retired.hits()), (0, 0));
                        gate.hit();
                        case.reach(&wire.close, 1);
                        case.reach(&wire.retired, 1);
                    } else {
                        peer.with(
                            |stream| Half::try_run(stream, b"x"),
                            |peer| {
                                case.reach(&wire.close, 1);
                                case.reach(&wire.retired, 1);
                                let reply = peer.finish().expect("peer finish").expect("peer I/O");
                                assert!(reply.is_empty());
                            },
                        )
                        .expect("peer spawn");
                    }
                },
            )
            .expect("listener lifecycle");
        assert_eq!(wire.eof_count(), 1);
        let events = wire.events.take();
        let [
            Event::Chunk(x),
            Event::Eof,
            actions @ ..,
            Event::Close,
            Event::Retired,
        ] = events.as_slice()
        else {
            panic!("unexpected lifecycle {events:?}");
        };
        assert_eq!(x, b"x");
        if let Some(gate) = release {
            assert_eq!(gate.hits(), 1);
            assert_eq!(
                actions,
                [
                    Event::ControlPrepared,
                    Event::ControlSent,
                    Event::ShutdownRequested,
                    Event::PeerEof,
                ]
            );
        } else {
            assert_eq!(actions, [Event::Timeout]);
        }
    }
}

#[test]
fn publishes_eof() {
    let wire = wire::Probe::new(Mode::FailOnEof);
    let mut setup =
        Listener::<receive::Delivery<receive::Borrowed, true, true>>::new::<4>(Default::default());
    setup.timing = Timing::Timeout(Duration::from_millis(100));
    setup
        .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(
            Probe::<true> {
                wire: &wire,
                ingress: Ingress::Armed,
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
                case.reach(&wire.close, 1);
                case.reach(&wire.retired, 1);
                assert!(Peer::try_read_all(&peer).expect("peer response").is_empty());
            },
        )
        .expect("listener lifecycle");
    assert_eq!(wire.eof_count(), 1);
    assert_eq!(
        wire.events.take(),
        [
            Event::Chunk(b"close before eof observation".to_vec()),
            Event::Timeout,
            Event::Wire(Fault::Truncated, None, 0),
            Event::Close,
            Event::Retired,
        ]
    );
}
