use crate::core::driver::route::table::conn;
use crate::core::io::transfer;
use crate::manifold::app::receive::limits;
use crate::net::read::Capacity;
use crate::net::read::Config;
use o3::depot::capacity;
use o3::{base::cell::region, depot::arena::linked::fifo};
use std::cell::Cell;
use std::mem::size_of;
use std::num;
pub(in crate::net) mod entry;
pub(crate) mod result;
mod state;
pub(crate) mod table;

pub(crate) use state::Push;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Activation {
    Active,
    Rejected,
}

const BYTES: num::NonZero<u32> = num::NonZero::<u32>::MIN.saturating_add((1 << 20) - 1);
const SLOTS: u32 = 4;
const MINIMUM: u32 = 256;
const CHUNKS: usize = 256;

pub(in crate::net::port) struct Chunk<R> {
    value: R,
    bytes: transfer::NonZero,
}

#[derive(Clone, Copy)]
pub(in crate::net) struct Plan {
    conns: conn::Capacity,
    slots: capacity::Count,
    shared: usize,
    receive: Config,
}

impl Plan {
    pub(in crate::net) const RETENTION: limits::Retention =
        limits::Retention::new(SLOTS as usize, MINIMUM as usize);

    pub(in crate::net) fn new(conns: conn::Capacity) -> Self {
        let slots = conns.scale::<SLOTS>().max(capacity::Count::new(MINIMUM));
        let shared = slots.get() - conns.entries().get();
        Self {
            conns,
            slots,
            shared,
            receive: Config {
                slots: num::NonZero::<u32>::MIN.saturating_add(slots.raw() - 1),
                chunks: num::NonZero::<u32>::MIN.saturating_add(CHUNKS as u32 - 1),
                bytes: BYTES,
            },
        }
    }

    pub(in crate::net) fn with_receive(mut self, receive: Config) -> Result<Self, Capacity> {
        let count = self.conns.count().get();
        if receive.slots.get() < count {
            return Err(Capacity {
                connections: self.conns,
                slots: receive.slots,
            });
        }
        self.slots = capacity::Count::new(receive.slots.get());
        self.shared = (receive.slots.get() - count) as usize;
        self.receive = receive;
        Ok(self)
    }

    pub(in crate::net) const fn connections(self) -> conn::Capacity {
        self.conns
    }

    pub(in crate::net) const fn count(self) -> capacity::Count {
        self.conns.entries()
    }
}

impl<R> Chunk<R> {
    pub(in crate::net::port) fn new(value: R) -> Option<Self>
    where
        R: transfer::Length,
    {
        let bytes = value.len().nonzero()?;
        Some(Self { value, bytes })
    }

    pub(in crate::net::port) fn into_value(self) -> R {
        self.value
    }
}

const _: () = assert!(size_of::<Chunk<u64>>() == 2 * size_of::<usize>());

pub(in crate::net::port) struct Input<'d> {
    queue: region::Value<region::Identity<'d>, fifo::Fifo>,
    bytes: Cell<u32>,
}

impl<'d> Input<'d> {
    pub(in crate::net::port) fn new(token: &region::Token<region::Identity<'d>>) -> Self {
        Self {
            queue: token.bind(fifo::Fifo::new()),
            bytes: Cell::new(0),
        }
    }

    pub(in crate::net::port) fn is_empty(&self) -> bool {
        self.bytes.get() == 0
    }
}

const _: () = assert!(size_of::<Input<'_>>() == 4 * size_of::<u32>());
