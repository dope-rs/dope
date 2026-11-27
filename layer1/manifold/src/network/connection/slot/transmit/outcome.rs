use dope_core::driver::result;
use send::reclaim;

use crate::network::connection;
use crate::network::wire::send;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Retention {
    Clear,
    Held,
}

#[derive(Clone, Copy)]
pub enum Progress {
    Submitted,
    Rejected(result::SubmitError),
    Idle,
    Ended,
    Discarded,
}

/// Native submission result with the credit of its selected reclaim policy.
#[must_use]
pub struct Handoff<P: reclaim::Policy> {
    pub(in crate::network::connection) progress: Progress,
    pub(in crate::network::connection) credit: P::Credit,
}

impl<P: reclaim::Policy> Handoff<P> {
    pub(in crate::network::connection) fn blocked() -> Self {
        Self {
            credit: P::empty(),
            progress: Progress::Idle,
        }
    }

    pub fn into_parts(self) -> (Progress, connection::Consumed) {
        (self.progress, connection::Consumed::proven(P::immediate(self.credit)))
    }
}

const _: () = {
    assert!(size_of::<Handoff<reclaim::OnComplete>>() == size_of::<Progress>());
    assert!(size_of::<Handoff<reclaim::OnSubmit>>() == size_of::<usize>());
};
