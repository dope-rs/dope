use dope_test::turn::Reach as _;

use std::{iter, net::Shutdown};

use crate::common::manifold::listener::defer::{
    preamble::{self, FRAMES, HANDSHAKE, PREFIX},
    script::{self, BODY_LEN},
};
use crate::common::scenario::case::Listener;
use dope_core::io::socket::option;
use dope_manifold::{app::env::Bundle, network::wire::Identity, timing::Throughput};
use dope_net::{
    link::egress,
    tcp::{StreamConfig, Tcp},
};
use dope_test::harness::{
    GUARD,
    peer::Peer,
    signals::{Gate, LocalGate, Progress as _},
};

#[test]
fn reports_early_frames() {
    for (listener, frames, wrote) in [
        (Listener::new::<16>(Default::default()), FRAMES, None),
        (
            Listener::new::<1>(Default::default()),
            &FRAMES[..1],
            Some(Gate::new()),
        ),
    ] {
        let closed = Gate::new();
        let admitted = LocalGate::new();
        let eof = LocalGate::new();
        let early = wrote.as_ref().map(|_| (admitted.handle(), eof.handle()));
        listener
            .direct(1)
            .run::<Bundle<Tcp, preamble::Preamble, Throughput>, _, _, _>(
                preamble::App {
                    frames,
                    gate: &closed,
                    early,
                },
                wrote.clone(),
                |case| {
                    let peer = Peer::at(case.inspect().local_addr())
                        .try_connect()
                        .expect("connect peer");
                    if let Some(wrote) = wrote {
                        case.reach(&admitted.handle(), 1);
                        assert_eq!(wrote.hits(), 0);
                    }
                    peer.write_all(HANDSHAKE).expect("final wire input");
                    case.reach(&closed, 1);
                    if early.is_some() {
                        assert_eq!(eof.handle().hits(), 1);
                    }
                    peer.nonblock(true);
                    let want = frames
                        .iter()
                        .flat_map(|frame| iter::once(PREFIX).chain(frame.iter().copied()));
                    assert!(case.drain(&peer).into_iter().eq(want));
                },
            )
            .expect("listener lifecycle");
    }
}

#[test]
fn recycle_resumes_waiter() {
    let setting = option::Buffer::try_from(1024_usize).expect("socket buffer size");
    let done = Gate::new();
    let deferred = Gate::new();
    let closed = Gate::new();
    Listener::new::<4>(Default::default())
        .direct(2)
        .stream(StreamConfig {
            send_buffer_size: Some(setting),
            no_delay: Some(option::Switch::On),
            ..Default::default()
        })
        .egress(egress::Config::shared(egress::Credit::fixed::<0, 0>()))
        .run::<Bundle<Tcp, Identity, Throughput>, _, _, _>(
            script::App {
                done: done.clone(),
                deferred: deferred.clone(),
                closed: closed.clone(),
            },
            Identity,
            |case| {
                let address = Peer::at(case.inspect().local_addr());
                let open = || {
                    let peer = address.try_connect().expect("connect peer");
                    peer.set_nodelay(true).expect("peer nodelay");
                    peer.write_wait(Some(GUARD)).expect("peer write timeout");
                    peer.write_all(b"open").expect("open wire");
                    peer.shutdown(Shutdown::Write).expect("peer half-close");
                    peer.nonblock(true);
                    peer
                };
                let peers = [open(), open()];
                case.reach(&done, 2);
                let third = open();
                case.reach(&deferred, 1);
                assert_eq!(done.hits(), 2);
                for peer in peers {
                    assert_eq!(case.drain(&peer).len(), BODY_LEN + 1);
                }
                case.reach(&done, 3);
                case.reach(&closed, 2);
                let fourth = open();
                case.reach(&done, 4);
                assert_eq!(deferred.hits(), 1);
                for peer in [third, fourth] {
                    assert_eq!(case.drain(&peer).len(), BODY_LEN + 1);
                }
                case.reach(&closed, 4);
            },
        )
        .expect("listener lifecycle");
}
