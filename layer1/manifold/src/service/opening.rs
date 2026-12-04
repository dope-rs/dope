use crate::client::conn::open;
use dope_core::driver::{route::Identity, schedule::clock};

use crate::client::attempt;

pub(crate) enum Opening<'d, E, ID: Identity> {
    Submitted,
    Deferred(open::Deferred),
    Failed {
        attempt: attempt::Id<'d, ID>,
        error: open::Failure<E>,
    },
    Backoff(clock::Deadline<'d>),
    Idle,
}
