use crate::{
    conn,
    stream::send::{Overflow, admit},
    wire::stream::Id,
};
use o3::{
    alloc,
    base::{cell::region, num::bounded},
    depot::{capacity, map::resident::Occupied},
};
use resident::slot::{self, plane, store, store::recv::map};
use state::{
    resident::{hash::Hash, node::Node, table},
    streams::closed,
    transmit::{queue, queue::budget},
};
use std::mem;

pub mod abandon;
mod build;
pub mod event;
pub mod id;
pub mod recv;
pub mod resident;
pub(crate) mod state;
mod streams;

pub use build::Build;
pub(super) use streams::Streams;

type Row<'a> = Occupied<'a, Node, Hash, { resident::MAX_GENERATION }>;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Error {
    NotEstablished,
    /// The send half rejected the nonempty input without retaining it.
    Discarded(admit::Cause),
    PeerLimit,
    Allocation {
        error: alloc::Error,
        requested: usize,
    },
    Capacity,
    Chunks(capacity::Shortage),
    Demand(Overflow),
    IdOverflow,
    InvalidDirection,
    InvalidStream,
    ValueOutOfRange,
}

impl From<budget::Denied> for Error {
    fn from(error: budget::Denied) -> Self {
        match error {
            budget::Denied::Blocked => Self::Capacity,
            budget::Denied::TooLarge => Self::ValueOutOfRange,
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub enum SendOutcome<T> {
    Accepted,
    Blocked(T),
    Failed { owner: T, error: Error },
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Event {
    Writable,
    Readable {
        id: Id,
    },
    Reset {
        id: Id,
        error_code: crate::errors::Code,
    },
    Stopped {
        id: Id,
        error_code: crate::errors::Code,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct BoundEvent<'conn> {
    event: Event,
    key: Option<resident::Key>,
    brand: region::Identity<'conn>,
}

impl<'conn> BoundEvent<'conn> {
    pub(in crate::conn) const fn new(
        brand: region::Identity<'conn>,
        event: Event,
        key: Option<resident::Key>,
    ) -> Self {
        Self { event, key, brand }
    }

    pub const fn event(self) -> Event {
        self.event
    }

    pub const fn key(self) -> Option<resident::Key> {
        self.key
    }

    pub const fn handle(self) -> Option<resident::Handle<'conn>> {
        let id = match self.event {
            Event::Writable => return None,
            Event::Readable { id } | Event::Reset { id, .. } | Event::Stopped { id, .. } => id,
        };
        let Some(key) = self.key else {
            return None;
        };
        Some(resident::Handle::new(resident::Local::new(id, key)))
    }
}

#[derive(Clone, Copy)]
pub(in crate::conn) struct Count(bounded::raw::U32<0, { conn::MAX_STREAMS as u32 }>);

impl Count {
    pub(in crate::conn) const fn from_u64(value: u64) -> Option<Self> {
        Self::from_usize(value as usize)
    }

    pub(in crate::conn) const fn from_usize(value: usize) -> Option<Self> {
        const { assert!(conn::MAX_STREAMS <= u32::MAX as u64) };
        match bounded::raw::U32::from_usize(value) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }

    pub(in crate::conn) const fn get(self) -> usize {
        self.0.into_usize()
    }

    pub(in crate::conn) const fn bounded(
        self,
    ) -> bounded::raw::U32<0, { conn::MAX_STREAMS as u32 }> {
        self.0
    }
}

#[derive(Clone, Copy)]
pub(in crate::conn) struct Capacities {
    resident: table::Capacity,
    send: slot::Capacity,
    receive: map::Limit,
    closed: closed::Plan,
}

impl Capacities {
    pub(in crate::conn) const fn new(local: [Count; 2], initial: [Count; 2]) -> Self {
        let closed = closed::Plan::new([local[0], initial[0], initial[1], initial[0]]);
        let send = slot::Capacity::new([local[0], local[1], initial[0]]);
        let receive = map::Limit::new([local[0], initial[0], initial[1]]);
        let resident = table::Capacity::new([local[0], local[1], initial[0], initial[1]]);
        Self {
            resident,
            send,
            receive,
            closed,
        }
    }
}

const _: () = assert!(mem::size_of::<Event>() == 3 * mem::size_of::<u64>());
const _: () = assert!(mem::size_of::<BoundEvent<'static>>() == 4 * mem::size_of::<u64>());
const _: () = assert!(mem::size_of::<Capacities>() == 5 * mem::size_of::<u32>());

type Core = store::Pool<queue::Side, queue::Entry, (), plane::RoundRobin>;
type Slot<'a> = store::Occupied<'a, queue::Side, queue::Entry, (), plane::RoundRobin>;
