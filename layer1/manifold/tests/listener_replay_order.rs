pub mod common;
use dope_test::fibers::Reach as _;

use std::{net::Shutdown, rc::Rc};

use common::{
    manifold::listener::defer::blocked::{self, Seen},
    scenario::case::Listener,
};
use dope_manifold::{app::env::Bundle, timing::Throughput};
use dope_net::tcp::Tcp;
use dope_test::harness::{peer::Peer, signals::Gate};

#[test]
fn replays_data_before_eof() {
    let state = Rc::new(blocked::State::default());
    let retired = Gate::new();
    let setup = Listener::new::<1>(Default::default());
    setup
        .run::<Bundle<Tcp, blocked::Wire, Throughput>, _, _, _>(
            blocked::App {
                retired: retired.clone(),
            },
            Rc::clone(&state),
            |case| {
                let peer = Peer::at(case.inspect().local_addr())
                    .try_connect()
                    .expect("connect peer");
                peer.write_all(b"x").expect("write request");
                peer.shutdown(Shutdown::Write).expect("peer half-close");
                case.reach(&state.attempts, 16);
                assert!(state.seen.take().is_empty());
                state.release.hit();
                case.reach(&retired, 1);
            },
        )
        .expect("listener lifecycle");
    assert_eq!(state.seen.take(), [Seen::Data(1), Seen::Eof]);
}
