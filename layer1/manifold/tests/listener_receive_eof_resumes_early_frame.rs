use dope_manifold::network::wire::terminal;
pub mod common;
use dope_test::fibers::Reach as _;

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
    let observe = {
        let admitted = admitted.clone();
        let wrote = wrote.clone();
        let eof = eof.clone();
        move |event: preamble::Event<'_>| match event {
            preamble::Event::Write(result) => {
                result.expect("preamble wire write");
                wrote.hit();
            }
            preamble::Event::Input { expected, actual } => assert_eq!(actual, expected),
            preamble::Event::Consumed { expected, actual } => assert_eq!(actual, expected),
            preamble::Event::Enqueued(result) => {
                assert!(matches!(result, Ok(())));
                admitted.hit();
            }
            preamble::Event::Chunk(bytes) => assert!(!bytes.is_empty()),
            preamble::Event::Eof(end) => {
                assert!(matches!(end, terminal::End::Read));
                eof.hit();
            }
        }
    };
    let setup = Listener::new::<1>(Default::default()).direct(1);
    setup
        .run::<Bundle<Tcp, preamble::Preamble<_>, Throughput>, _, _, _>(
            preamble::App {
                frames: &FRAMES[..1],
                gate: closed.clone(),
                observe: observe.clone(),
            },
            preamble::Runtime(observe, true),
            |case| {
                let peer = Peer::at(case.inspect().local_addr())
                    .try_connect()
                    .expect("connect peer");
                case.reach(&admitted, 1);
                assert_eq!(wrote.hits(), 0);
                peer.write_all(HANDSHAKE).expect("final wire input");
                case.reach(&closed, 1);
                assert_eq!(eof.hits(), 1);
                let want: Vec<_> = iter::once(PREFIX)
                    .chain(FRAMES[0].iter().copied())
                    .collect();
                peer.nonblock(true);
                let reply = case.drain(&peer);
                assert_eq!(reply, want);
            },
        )
        .expect("listener lifecycle");
}
