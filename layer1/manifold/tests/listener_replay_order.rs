pub mod common;
use dope_test::turn::Reach as _;

use std::{cell::Cell, net::Shutdown, rc::Rc};

use common::{
    manifold::listener::defer::blocked::{self, Reply, Seen},
    scenario::case::Listener,
};
use dope_manifold::{app::env::Bundle, network::conn::Cause, timing::Throughput};
use dope_net::tcp::Tcp;
use dope_test::harness::{peer::Peer, signals::Gate};

#[test]
fn replay_close_order() {
    for (reply, attempts, cut, cause) in [
        (Reply::Continue, 16, false, Cause::PeerEof),
        (Reply::Close, 1, false, Cause::Handler),
        (Reply::Fail, 1, false, Cause::Application),
        (Reply::Continue, 1, true, Cause::Wire),
    ] {
        let state = Rc::new(blocked::State::default());
        state.truncated.set(cut);
        let retired = Gate::new();
        let causes = Rc::new(Cell::new(Vec::new()));
        let setup = Listener::new::<1>(Default::default());
        setup
            .run::<Bundle<Tcp, blocked::Wire, Throughput>, _, _, _>(
                blocked::App {
                    retired: retired.clone(),
                    reply,
                    causes: Rc::clone(&causes),
                },
                Rc::clone(&state),
                |case| {
                    let peer = Peer::at(case.inspect().local_addr())
                        .try_connect()
                        .expect("connect peer");
                    peer.write_all(b"x").expect("write request");
                    peer.shutdown(Shutdown::Write).expect("peer half-close");
                    case.reach(&state.attempts, attempts);
                    assert!(state.seen.take().is_empty());
                    state.release.hit();
                    case.reach(&retired, 1);
                },
            )
            .expect("listener lifecycle");
        if matches!(reply, Reply::Continue) {
            assert_eq!(state.seen.take(), [Seen::Data(1), Seen::Eof]);
        }
        assert_eq!(causes.take(), [cause, cause]);
    }
}
