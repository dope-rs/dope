use crate::{
    conn,
    stream::{
        self,
        send::{self, Buffer, Overflow, admit},
    },
    wire::{stream::Id, varint},
};
use o3::{
    alloc,
    base::{cell::region, marker::ThreadBound, num::bounded},
    depot::{self, capacity, queue::pool},
};
use resident::slot::{self, plane, store, store::recv::map};
use state::{
    resident::table,
    streams::closed,
    transmit::{queue, queue::budget},
};
use std::{marker::PhantomData, mem};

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

/// Original input and its exact capacity under one unchanged send-map loan.
pub struct Admission<'a, 'd, W: send::raw::Batch<'d>, const TRACKED: usize = 1> {
    owner: W::Admitted,
    map: &'a mut queue::Map<'d>,
    handle: queue::Handle,
    chunks: capacity::Count,
    append: varint::Span,
    next: usize,
    charge: stream::Charge,
    effects: conn::Effects<TRACKED, &'a mut u8>,
}

impl<'d, W: send::raw::Batch<'d>, const TRACKED: usize> Admission<'_, 'd, W, TRACKED> {
    pub fn get(&self) -> &W::Admitted {
        &self.owner
    }

    pub fn wire_bytes(&self) -> usize {
        self.charge.wire_bytes
    }

    pub fn commit(self) {
        use o3::depot::index::Initialized;
        let Self {
            owner,
            map,
            handle,
            chunks,
            append,
            next,
            charge,
            mut effects,
        } = self;
        let queue::Map { core, data } = map;
        // SAFETY: the same exclusive map retained this admitted slot unchanged.
        let mut entry: Slot<'_> =
            unsafe { depot::raw::Proof::<_, Initialized<()>>::new((core, handle.0)) }.into();
        // SAFETY: this row and its native lane retain their original fixed domain.
        let lane: pool::raw::Lane<'_, Buffer<'d>> =
            unsafe { depot::raw::Proof::new((&mut data.lanes, handle.index())) }.into();
        // SAFETY: this private admission retains the original W, count and map.
        // No source or native store mutation escaped the capacity approval.
        let nodes = unsafe { lane.reserve(chunks) };
        let boundary = unsafe { W::publish(owner, nodes) };
        data.budget.commit(charge, &mut data.buffers);
        entry.get_mut().append(append, boundary);
        data.pending = next;
        queue::Occupied { entry, data }.refresh(true);

        effects.insert(conn::Effects::STREAMS);
    }
}

/// The original input whose terminal stream requires disposal, not publication.
pub struct Discard<'a, 'd, W, const TRACKED: usize = 1> {
    owner: W,
    cause: admit::Cause,
    domain: PhantomData<(fn(&'d ()) -> &'d (), ThreadBound)>,
    effects: conn::Effects<TRACKED, &'a mut u8>,
}

impl<'d, W, const TRACKED: usize> Discard<'_, 'd, W, TRACKED> {
    pub fn get(&self) -> &W {
        &self.owner
    }

    pub const fn cause(&self) -> admit::Cause {
        self.cause
    }
}

impl<'d, W: send::raw::Batch<'d>, const TRACKED: usize> Discard<'_, 'd, W, TRACKED> {
    pub fn commit(mut self) {
        drop(self.owner.admit());

        self.effects.insert(conn::Effects::STREAMS);
    }
}

type Core = store::Pool<queue::Side, queue::Entry, (), plane::RoundRobin<queue::Side>>;
type Slot<'a, P = ()> =
    store::Occupied<'a, queue::Side, queue::Entry, (), plane::RoundRobin<queue::Side>, P>;
