use dope_core::{driver::result, io::transfer};
use send::reclaim;

use crate::network::conn::Consumed;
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
pub struct Handoff<C: reclaim::Credit> {
    pub(in crate::network::conn) progress: Progress,
    pub(in crate::network::conn) credit: C,
}

impl<C: reclaim::Credit> Handoff<C> {
    pub(in crate::network::conn) fn empty(progress: Progress) -> Self {
        Self {
            credit: C::EMPTY,
            progress,
        }
    }

    pub fn into_parts(self) -> (Progress, Consumed) {
        (self.progress, Consumed::proven(self.credit.immediate()))
    }
}

const _: () = {
    assert!(size_of::<Handoff<reclaim::Exact>>() == size_of::<Progress>());
    assert!(
        size_of::<Handoff<transfer::Len>>()
            == if cfg!(target_os = "macos") {
                32
            } else {
                size_of::<usize>()
            }
    );
};
