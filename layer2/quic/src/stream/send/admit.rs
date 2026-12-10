use crate::wire::stream::Id;

/// Exact stream source presented to one atomic send admission.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Source(Id);

impl Source {
    pub const fn new(id: Id) -> Self {
        Self(id)
    }

    pub const fn id(self) -> Id {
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
pub enum Outcome<W, E> {
    Published,
    Discarded(Cause),
    Blocked { owner: W },
    Failed { owner: W, error: E },
}

const _: () = assert!(size_of::<Source>() == size_of::<u64>());
