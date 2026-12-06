pub(super) mod udp;

use std::borrow::Borrow as _;

use dope::{
    core::{driver::schedule::clock, io::transfer::Length as _},
    manifold::network::datagram::send,
};
use o3::{base::cell::region, mem::slot};

use crate::{lookup::error, storage, wire::frames};

fn settle<'s, 'd, const LANES: usize, const ADDRESSES: usize>(
    db: &storage::State<'s, 'd, LANES, ADDRESSES>,
    state: send::Outcome,
    done: slot::Occupied<'_, send::Payload<frames::Datagram>>,
    at: clock::Moment<'d>,
    token: &mut region::Token<region::Identity<'d, 1>>,
) {
    let expected = done.value.len();
    let cause = match state {
        send::Outcome::Sent(sent) if expected == sent => return,
        send::Outcome::Sent(sent) => {
            error::Kind::Datagram(error::Datagram::Partial { sent, expected })
        }
        send::Outcome::Failed(errno) | send::Outcome::GsoFailed(errno) => {
            error::Kind::Transport { errno }
        }
        send::Outcome::Submit(error) => error::Kind::Datagram(error::Datagram::Submit(error)),
        send::Outcome::Shutdown => error::Kind::Datagram(error::Datagram::Shutdown),
    };
    let datagram: &frames::Datagram = done.value.borrow();
    let (id, epoch) = datagram.transaction();
    let addr = done.destination;
    drop(done);
    db.queries
        .fail_udp(token, id, epoch, addr, cause, at.into_raw());
}
