use crate::core::driver::route::table::conn;
use crate::core::io::transfer;
use crate::manifold::app::receive::limits;
use crate::net::read::Capacity;
use crate::net::read::Config;
use o3::depot::{capacity, queue::pool};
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
    queues: pool::Plan<num::NonZero<u32>>,
    receive: Config,
}

impl Plan {
    pub(in crate::net) const RETENTION: limits::Retention =
        limits::Retention::new(SLOTS as usize, MINIMUM as usize);

    pub(in crate::net) fn new(conns: conn::Capacity) -> Self {
        let slots = conns.scale::<SLOTS>().max(capacity::Count::new(MINIMUM));
        let Ok(queues) = pool::Plan::fair(slots.get(), conns.entries().get()) else {
            unreachable!("capacity")
        };
        Self {
            conns,
            queues,
            receive: Config {
                slots: num::NonZero::<u32>::MIN.saturating_add(slots.raw() - 1),
                chunks: num::NonZero::<u32>::MIN.saturating_add(CHUNKS as u32 - 1),
                bytes: BYTES,
            },
        }
    }

    pub(in crate::net) fn with_receive(mut self, receive: Config) -> Result<Self, Capacity> {
        let Ok(queues) = pool::Plan::fair(receive.slots.get() as usize, self.count().get()) else {
            return Err(Capacity {
                connections: self.conns,
                slots: receive.slots,
            });
        };
        self.queues = queues;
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
