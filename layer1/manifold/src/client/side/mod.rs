use dope_net::link::egress::data;
use std::{marker::PhantomData, mem};

use dope_core::driver::route::{
    Identity, KeyTag,
    table::{self, conn},
};

use crate::{
    client::{attempt, conn::Id},
    network::client::topology::plan,
};
pub(in crate::client) mod complete;
mod error;
pub mod mode;
pub(crate) mod startup;
pub use error::Error;
pub mod registry;

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Capacities {
    primary: conn::Capacity,
    total: conn::Capacity,
}

impl Capacities {
    pub const fn standard(primary: conn::Capacity) -> Self {
        Self {
            primary,
            total: primary,
        }
    }

    pub(crate) const fn primary(self) -> conn::Capacity {
        self.primary
    }

    pub(crate) const fn total(self) -> conn::Capacity {
        self.total
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct Capacity<M = plan::Side>(Capacities, crate::Family<M>);

impl<M> Capacity<M> {
    pub fn try_new(primary: conn::Capacity) -> Result<Self, table::Invalid>
    where
        M: plan::Mode,
    {
        let mut counts = Capacities::standard(primary);
        if M::SIDE_SOCKETS {
            counts.total = conn::Capacity::try_from(primary.scale::<2>().get())?;
        }
        Ok(Self(counts, PhantomData))
    }

    pub const fn primary(&self) -> conn::Capacity {
        self.0.primary()
    }

    pub const fn total(&self) -> conn::Capacity {
        self.0.total()
    }

    pub(crate) const fn capacities(&self) -> Capacities {
        self.0
    }
}

#[must_use = "an side ticket must be settled terminally"]
pub struct Ticket<'d, ID: Identity = KeyTag<0>> {
    target: Id<'d, ID>,
}

impl<'d, ID: Identity> Ticket<'d, ID> {
    pub const fn target(&self) -> Id<'d, ID> {
        self.target
    }
}

/// Affine authority to finish one abandoned side request.
#[must_use = "an side cancellation must be finished terminally"]
pub(in crate::client) struct Cancellation<'d, ID: Identity = KeyTag<0>> {
    target: Id<'d, ID>,
}

impl<'d, ID: Identity> Cancellation<'d, ID> {
    pub(in crate::client) const fn target(&self) -> Id<'d, ID> {
        self.target
    }
}

pub struct Disabled;

#[repr(transparent)]
pub struct Enabled<R> {
    pub(crate) registry: R,
}
impl<'r, 'd, I: data::StableOwner<'d> + 'd, ID: Identity> Enabled<&'r registry::Table<'d, I, ID>> {
    pub const fn new(registry: &'r registry::Table<'d, I, ID>) -> Self {
        Self { registry }
    }
}
#[repr(transparent)]
pub struct Primary<'d, ID: Identity>(attempt::Id<'d, ID>);

impl<'d, ID: Identity> Primary<'d, ID> {
    pub(in crate::client) const fn new(attempt: attempt::Id<'d, ID>) -> Self {
        Self(attempt)
    }

    pub(crate) const fn attempt(&self) -> attempt::Id<'d, ID> {
        self.0
    }
}

const _: () = assert!(
    mem::size_of::<Cancellation<'static, KeyTag<0>>>() == mem::size_of::<Id<'static, KeyTag<0>>>()
);
const _: () = assert!(mem::size_of::<Disabled>() == 0);
const _: () = assert!(mem::size_of::<(Disabled, (), Capacities)>() == mem::size_of::<Capacities>());
const _: () =
    assert!(mem::align_of::<(Disabled, (), Capacities)>() == mem::align_of::<Capacities>());
const _: () = assert!(mem::size_of::<Capacity>() == 2 * mem::size_of::<u32>());
const _: () = assert!(mem::size_of::<Enabled<u64>>() == mem::size_of::<u64>());
const _: () = assert!(mem::align_of::<Enabled<u64>>() == mem::align_of::<u64>());
const _: () = assert!(
    mem::size_of::<Primary<'static, KeyTag<0>>>()
        == mem::size_of::<attempt::Id<'static, KeyTag<0>>>()
);
