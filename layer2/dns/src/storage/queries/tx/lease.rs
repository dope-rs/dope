use std::mem;

use crate::{
    Frame,
    storage::queries::tx::{Cookie, Epoch, Removed},
    wire::Id,
};

#[must_use = "an allocated DNS transaction must remain owned until release"]
pub(in crate::storage::queries) enum Lease<'s> {
    Udp(Udp<'s>),
    Tcp(Occupied),
}

#[must_use = "an allocated UDP transaction must enter the waiting state"]
pub(in crate::storage::queries) struct Udp<'s> {
    pub(super) removed: Removed<'s>,
    epoch: Epoch,
    cookie: Cookie,
}

#[must_use = "an allocated TCP transaction must enter the waiting state"]
pub(in crate::storage::queries) struct Tcp;

#[must_use = "an admitted TCP transaction must enter the waiting state"]
pub(crate) struct Commit(Id);

#[must_use = "an occupied TCP identity must remain held until release"]
pub(in crate::storage::queries) struct Occupied(Id);

impl<'s> Udp<'s> {
    pub(in crate::storage::queries) fn id(&self) -> Id {
        Id::from_ordinal(self.removed.index())
    }

    pub(in crate::storage::queries) const fn cookie(&self) -> Cookie {
        self.cookie
    }

    pub(in crate::storage::queries) const fn epoch(&self) -> Epoch {
        self.epoch
    }

    pub(in crate::storage::queries::tx) const fn new(
        removed: Removed<'s>,
        epoch: Epoch,
        cookie: Cookie,
    ) -> Self {
        Self {
            removed,
            epoch,
            cookie,
        }
    }
}

impl Tcp {
    pub(in crate::storage::queries::tx) const fn new() -> Self {
        Self
    }

    pub(in crate::storage::queries) const fn commit<'s>(self, commit: Commit) -> Lease<'s> {
        let Self = self;
        Lease::Tcp(Occupied(commit.0))
    }

    pub(in crate::storage::queries) fn cancel(self, returned: Frame) -> Occupied {
        let Self = self;
        Occupied(*returned.tag())
    }
}

impl Commit {
    pub(in crate::storage::queries) const fn new(id: Id) -> Self {
        Self(id)
    }
}

impl Occupied {
    pub(in crate::storage::queries) const fn id(&self) -> Id {
        self.0
    }
}

const _: () = {
    assert!(mem::size_of::<Tcp>() == 0);
    assert!(mem::size_of::<Commit>() == mem::size_of::<Id>());
    assert!(mem::size_of::<Occupied>() == mem::size_of::<Id>());
};
