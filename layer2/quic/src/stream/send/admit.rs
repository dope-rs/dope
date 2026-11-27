use crate::{conn::stream, wire};

pub use stream::{Admission, Discard};

/// Exact stream source presented to one atomic send admission.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Source(wire::stream::Id);

impl Source {
    pub const fn new(id: wire::stream::Id) -> Self {
        Self(id)
    }

    pub const fn id(self) -> wire::stream::Id {
        self.0
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Cause {
    PeerRetired,
    Reset,
    Finished,
    Retired,
}

#[must_use]
pub enum Outcome<'a, 'd, W: crate::stream::send::raw::Batch<'d>, E, const RECONCILE: bool = false> {
    Admitted(Admission<'a, 'd, W, RECONCILE>),
    Discarded(Discard<'a, 'd, W, RECONCILE>),
    Blocked { owner: W },
    Failed { owner: W, error: E },
}

const _: () = assert!(size_of::<Source>() == size_of::<u64>());
