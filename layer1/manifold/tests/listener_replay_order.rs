pub mod common;
use dope_test::fibers::Reach as _;

use std::{cell::Cell, net::Shutdown, rc::Rc};

use common::{
    manifold::listener::defer::blocked::{self, Reply, Seen},
    scenario::case::Listener,
};
use dope_manifold::{app::env::Bundle, network::conn::Cause, timing::Throughput};
use dope_net::tcp::Tcp;
use dope_test::harness::{peer::Peer, signals::Gate};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Peering {
    Eof,
    Truncated,
}

fn close(reply: Reply, attempts: u32, peering: Peering) -> (Vec<Seen>, Vec<Cause>) {
    let state = Rc::new(blocked::State::default());
    state.truncated.set(peering == Peering::Truncated);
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
    (state.seen.take(), causes.take())
}

#[test]
fn replays_data_before_eof() {
    let (seen, causes) = close(Reply::Continue, 16, Peering::Eof);
    assert_eq!(seen, [Seen::Data(1), Seen::Eof]);
    assert_eq!(causes, [Cause::PeerEof, Cause::PeerEof]);
}

#[test]
fn handler_close_is_cause() {
    let (_, causes) = close(Reply::Close, 1, Peering::Eof);
    assert_eq!(causes, [Cause::Handler, Cause::Handler]);
}

#[test]
fn handler_failure_is_cause() {
    let (_, causes) = close(Reply::Fail, 1, Peering::Eof);
    assert_eq!(causes, [Cause::Application, Cause::Application]);
}

#[test]
fn wire_failure_is_cause() {
    let (seen, causes) = close(Reply::Continue, 1, Peering::Truncated);
    assert_eq!(seen, [Seen::Data(1), Seen::Eof]);
    assert_eq!(causes, [Cause::Wire, Cause::Wire]);
}
