pub mod common;
use dope_test::turn::Reach as _;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use std::{iter, net::Shutdown};

use common::manifold::listener::defer::{
    preamble::{self, FRAMES, HANDSHAKE, PREFIX},
    script::{self, BODY_LEN},
};
use common::scenario::case::Listener;
use dope_core::io::socket::option;
use dope_manifold::{app::env::Bundle, network::wire::Identity, timing::Throughput};
use dope_net::{
    link::egress,
    tcp::{StreamConfig, Tcp},
};
use dope_test::{
    alloc::Tracker,
    harness::{
        GUARD,
        peer::Peer,
        signals::{Gate, Progress as _},
    },
};

#[test]
fn reports_early_frames() {
    let gate = Gate::new();
    Listener::new::<16>(Default::default())
        .direct(1)
        .run::<Bundle<Tcp, preamble::Preamble, Throughput>, _, _, _>(
            preamble::App {
                frames: FRAMES,
                gate: &gate,
                early: None,
            },
            None,
            |case| {
                Peer::at(case.inspect().local_addr())
                    .with(
                        |stream| {
                            stream.write_all(HANDSHAKE)?;
                            Peer::try_read_all(stream)
                        },
                        |peer| {
                            case.reach(&gate, 1);
                            let got = peer.finish().expect("finish peer").expect("peer I/O");
                            let want = FRAMES
                                .iter()
                                .flat_map(|frame| iter::once(PREFIX).chain(frame.iter().copied()));
                            assert!(got.into_iter().eq(want));
                        },
                    )
                    .expect("spawn handshake peer");
            },
        )
        .expect("listener lifecycle");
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
