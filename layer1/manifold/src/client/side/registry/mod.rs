use std::cell::{Cell, UnsafeCell};

use dope_core::driver::{
    route::{Identity, KeyTag, table::conn::Capacity},
    schedule::{ready, ready::wake},
};
use dope_net::link::egress::data;
use o3::{alloc, depot::map::direct};

use crate::{client::conn, network::connection::pool};

mod store;

pub(in crate::client) enum Rejection {
    Empty,
    Settled,
}

#[repr(u8)]
pub(in crate::client) enum Queue {
    Empty,
    Pending,
}

pub(in crate::client) struct Pending {
    pub ready: bool,
    pub deferred: bool,
    pub cancel: bool,
}

impl Pending {
    pub(in crate::client) fn intake(&self) -> Queue {
        if self.ready || self.deferred {
            Queue::Pending
        } else {
            Queue::Empty
        }
    }
}

const _: () = {
    assert!(std::mem::size_of::<Queue>() == std::mem::size_of::<bool>());
    assert!(std::mem::align_of::<Queue>() == std::mem::align_of::<bool>());
};

#[derive(Debug, Eq, PartialEq)]
pub enum Cause<'d, ID: Identity = KeyTag<0>> {
    Stale,
    Slot(direct::Error<pool::Key<'d, ID>>),
}

#[must_use]
pub struct Rejected<'d, B, ID: Identity = KeyTag<0>> {
    target: conn::Id<'d, ID>,
    payload: B,
    waiter: wake::Waker<'d>,
    cause: Cause<'d, ID>,
}

impl<'d, B, ID: Identity> Rejected<'d, B, ID> {
    pub const fn cause(&self) -> &Cause<'d, ID> {
        &self.cause
    }

    pub fn into_parts(self) -> (conn::Id<'d, ID>, B, wake::Waker<'d>) {
        (self.target, self.payload, self.waiter)
    }
}

pub struct Registry<'d, B: data::raw::StableOwner<'d> + 'd, ID: Identity = KeyTag<0>> {
    slots: UnsafeCell<store::Table<'d, B, ID>>,
    ready: Cell<Option<ready::Target<'d>>>,
}

impl<'d, B: data::raw::StableOwner<'d> + 'd, ID: Identity> Registry<'d, B, ID> {
    pub fn try_new(capacity: Capacity) -> Result<Self, alloc::Error> {
        Ok(Self {
            slots: UnsafeCell::new(store::Table::try_new(capacity.entries())?),
            ready: Cell::new(None),
        })
    }

    pub fn ready_target(&self) -> Option<ready::Target<'d>> {
        self.ready.get()
    }

    pub(in crate::client) fn start(&self, target: ready::Target<'d>) {
        self.ready.set(Some(target));
    }

    pub(in crate::client) fn close_intake(&self) {
        self.ready.set(None);
    }
}
