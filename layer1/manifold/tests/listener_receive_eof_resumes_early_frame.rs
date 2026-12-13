pub mod common;
use dope_test::turn::Reach as _;

use std::iter;

use common::{
    manifold::listener::defer::preamble::{self, FRAMES, HANDSHAKE, PREFIX},
    scenario::case::Listener,
};
use dope_manifold::{app::env::Bundle, timing::Throughput};
use dope_net::tcp::Tcp;
use dope_test::harness::{
    peer::Peer,
    signals::{Gate, Progress as _},
};

#[test]
fn eof_resumes_early_frame() {
    let admitted = Gate::new();
    let wrote = Gate::new();
    let eof = Gate::new();
    let closed = Gate::new();
    Listener::new::<1>(Default::default())
        .direct(1)
        .run::<Bundle<Tcp, preamble::Preamble, Throughput>, _, _, _>(
            preamble::App {
                frames: &FRAMES[..1],
                gate: &closed,
                early: Some((&admitted, &eof)),
            },
            Some(wrote.clone()),
            |case| {
                let peer = Peer::at(case.inspect().local_addr())
                    .try_connect()
                    .expect("connect peer");
                case.reach(&admitted, 1);
                assert_eq!(wrote.hits(), 0);
                peer.write_all(HANDSHAKE).expect("final wire input");
                case.reach(&closed, 1);
                assert_eq!(eof.hits(), 1);
                peer.nonblock(true);
                let reply = case.drain(&peer);
                assert!(
                    reply
                        .iter()
                        .copied()
                        .eq(iter::once(PREFIX).chain(FRAMES[0].iter().copied()))
                );
            },
        )
        .expect("listener lifecycle");
}
