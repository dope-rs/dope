use std::{marker, mem};

use crate::client::{app::connect, conn, open};
use crate::network::connection::event::ConnectError;
use crate::network::{
    connection::{pool::outbound::AddressTable, slot::types},
    wire,
};
pub(crate) use contract::Contract;
use dope_core::{
    driver::{
        result,
        route::{Identity, KeyTag, indices},
        schedule::ready,
    },
    io::socket::option,
};
use dope_net::tcp;
use o3::{
    base::{cell::region, num::bounded},
    depot::{arena::slab::key, capacity},
};
pub(crate) use report::Report;

use crate::client::attempt::queue::storage;

/// Attempt ownership classifiers used by connector control implementations.
pub mod mode;
pub mod queue;

mod contract;

mod report;

#[derive(Clone, Copy, Debug)]
pub enum ConnectFault {
    Transport(ConnectError),
    Attempt(key::Observation),
    Cleanup {
        cause: ConnectError,
        error: key::Observation,
    },
    ConnectTimeout,
    RuntimeShutdown,
}

/// Identity of one frozen transport connection attempt.
#[derive(Debug)]
pub struct Tag<'d, ID: Identity>(marker::PhantomData<fn(region::Identity<'d>) -> ID>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct Id<'d, ID: Identity = KeyTag<0>> {
    handle: storage::Key<Tag<'d, ID>>,
}

impl<ID: Identity> Id<'_, ID> {
    pub(crate) fn from_epoch(slot: indices::SlotIndex, epoch: key::Generation) -> Self {
        Self {
            handle: storage::Key::new(bounded::raw::U32::from_one(slot.into()), epoch),
        }
    }

    pub const fn generation(self) -> key::Generation {
        self.handle.generation()
    }

    pub const fn index(self) -> bounded::raw::U32<0, { u32::MAX - 1 }> {
        self.handle.index()
    }
}

/// A peer paired with an already validated, owned kernel tuning plan.
///
/// An unchecked transport configuration cannot enter the attempt queue.
pub struct StreamTarget<T: dope_net::Transport> {
    pub(crate) peer: T::Prepared,
    pub(crate) options: option::Set,
}

impl<T: dope_net::Transport> StreamTarget<T> {
    pub fn new(peer: &T::Addr, opts: option::Set) -> Self {
        Self {
            peer: T::Prepared::from(peer),
            options: opts,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Transition {
    Applied,
    Stale,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Connection<R = ()> {
    Applied(R),
    Stale,
    Disabled,
    Retired,
    Exhausted,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ResizeError {
    pub(super) requested: capacity::Count,
    pub(super) available: capacity::Count,
}

impl ResizeError {
    pub const fn requested(self) -> capacity::Count {
        self.requested
    }

    pub const fn available(self) -> capacity::Count {
        self.available
    }
}

/// Library-owned connector scheduling state machine.
/// This SPI is sealed so target retries and terminal transitions stay
/// owned by the built-in queue or service pool.
pub trait Control<'d, T: dope_net::Transport, ID: Identity = KeyTag<0>>: Contract<'d, ID> {
    type Mode: mode::Mode;
    type Discovery;
    const WAKE_ON_INSTALL: bool = false;
    type Error;

    fn capacity(&self) -> capacity::Count;
    fn is_pending(&self) -> bool;
    /// Records terminal admission for a live owner and returns its exact error.
    /// The owner remains active until its actual retirement.
    fn rejected(&mut self, key: Id<'d, ID>, error: result::SubmitError) -> result::SubmitError;
    fn kill(&mut self, key: Id<'d, ID>, cause: Option<open::Exhaustion>)
    -> Result<(), Self::Error>;
}

/// Admits a completed native connection against the current driver-owned state.
pub(crate) trait Connected<'d, T, ID, M>: Control<'d, T, ID>
where
    T: dope_net::Transport,
    ID: Identity,
    M: connect::Mode,
{
    type Target;

    fn connected(
        &mut self,
        key: Id<'d, ID>,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> Result<Connection<Self::Target>, Self::Error>;

    fn activation<'source, 'w, W>(
        &'source self,
        key: Id<'d, ID>,
        target: Self::Target,
        control: &types::Control<'w, 'd, ID, W>,
        peers: &'source AddressTable<'d, ID, T::Prepared>,
        lifetime: conn::Lifetime<'d, ID>,
        ready: ready::Target<'d>,
    ) -> M::Activation<'source, 'd, ID, Self::Receipt, Self::Target>
    where
        'd: 'w,
        ID: 'w,
        W: wire::Spec + 'w;
}

const _: () = {
    assert!(mem::size_of::<Id<'static>>() == mem::size_of::<key::Parts>());
    assert!(mem::align_of::<Id<'static>>() == mem::align_of::<key::Parts>());
    assert!(mem::size_of::<Option<Id<'static>>>() == mem::size_of::<Id<'static>>());
    assert!(mem::size_of::<Connection>() == 1);
    assert!(mem::size_of::<Option<Connection>>() == 1);
};
const _: () = assert!(
    mem::size_of::<StreamTarget<tcp::Tcp>>()
        == mem::size_of::<(<tcp::Tcp as dope_net::Transport>::Prepared, option::Set)>()
);

/// An attempt identity retained with the exact source that reported it.
///
/// The source borrow prevents its storage from moving or being reclaimed while
/// this receipt exists. A copied attempt identifier cannot create a receipt.
pub struct Completion<'source, 'd, ID: Identity = KeyTag<0>, R = ()> {
    key: Id<'d, ID>,
    source: R,
    owner: marker::PhantomData<&'source ()>,
}

impl<'source, 'd, ID: Identity, R> Completion<'source, 'd, ID, R> {
    pub(in crate::client) fn reported<C: Contract<'d, ID, Receipt = R>>(
        key: Id<'d, ID>,
        control: &'source C,
    ) -> Self {
        Self {
            key,
            source: control.receipt(),
            owner: marker::PhantomData,
        }
    }

    pub const fn id(&self) -> Id<'d, ID> {
        self.key
    }
}
