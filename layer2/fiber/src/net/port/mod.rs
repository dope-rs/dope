use std::{cell, marker, mem::size_of, num};

use o3::{
    base::cell::region,
    depot::{
        arena::linked::{self, fifo},
        capacity,
    },
};

use crate::{
    core::{driver::route::table::conn, io::transfer},
    manifold::app::receive::limits,
    net::{
        error::read,
        read::{Capacity, Config},
    },
};

pub(crate) mod active;
pub(in crate::net) mod entry;
pub(crate) mod result;
mod state;
pub(crate) mod table;

pub(crate) use state::Push;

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

#[derive(Default)]
struct State {
    queue: fifo::Fifo,
    bytes: u32,
}

pub(in crate::net::port) struct Queue<'d, R> {
    storage: linked::raw::Store<Chunk<R>>,
    shared: cell::Cell<usize>,
    region: marker::PhantomData<&'d mut region::Token<region::Identity<'d>>>,
    receive: Config,
}

impl<'d, R> Queue<'d, R> {
    pub(in crate::net) fn retention(&self) -> limits::Retention {
        limits::Retention::new(0, self.receive.slots.get() as usize)
    }

    /// # Safety
    /// The retained row belongs to this original queue owner.
    pub(in crate::net::port) unsafe fn push(
        &self,
        input: &cell::UnsafeCell<State>,
        chunk: Chunk<R>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), (R, read::Local)> {
        let Chunk { value, bytes } = chunk;
        // SAFETY: the matching region token excludes other loans to this row.
        let state = unsafe { &mut *input.get() };
        if state.queue.len() >= self.receive.chunks.get() as usize {
            return Err((
                value,
                read::Local::ChunkCountTooLarge {
                    actual: read::Chunks::new(state.queue.len() + 1),
                    maximum: read::Chunks::new(self.receive.chunks.get() as usize),
                },
            ));
        }
        let weight = bytes.into_nonzero();
        let held = state.bytes;
        let Some(total) = weight
            .checked_add(held)
            .filter(|total| *total <= self.receive.bytes)
        else {
            return Err((
                value,
                read::Local::BufferedBytesTooLarge {
                    actual: read::Buffer::new(u64::from(held) + u64::from(weight.get())),
                    maximum: read::Buffer::new(u64::from(self.receive.bytes.get())),
                },
            ));
        };
        if !state.queue.is_empty() {
            let Some(shared) = self.shared.get().checked_sub(1) else {
                return Err((value, read::Local::RetentionExhausted));
            };
            self.shared.set(shared);
        }
        state.bytes = total.get();
        // SAFETY: the retained row owns this partition with unchanged external accounting.
        let queue =
            unsafe { linked::raw::Bound::<_, _, false>::new(&mut state.queue, &self.storage) };
        // SAFETY: the first-row entitlement or shared debit admits this exact slot.
        unsafe { linked::raw::Vacant::reserve(queue) }.append(Chunk { value, bytes });
        Ok(())
    }

    /// # Safety
    /// The retained row belongs to this original queue owner.
    pub(in crate::net::port) unsafe fn pop_state(
        &self,
        input: &cell::UnsafeCell<State>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> (Option<R>, bool) {
        // SAFETY: this matching exclusive token retains the row and its arena.
        let state = unsafe { &mut *input.get() };
        let held = state.queue.len();
        let mut queue =
            unsafe { linked::raw::Bound::<_, _, false>::new(&mut state.queue, &self.storage) };
        let Some(Chunk { value, bytes }) = queue.pop_front() else {
            return (None, true);
        };
        state.bytes = state.bytes.wrapping_sub(bytes.into_nonzero().get());
        if held > 1 {
            // The removed front owns one shared charge; the pool bounds its refund.
            self.shared.set(self.shared.get() + 1);
        }
        (Some(value), state.queue.is_empty())
    }
}

const _: () = {
    assert!(size_of::<Queue<'static, u64>>() == size_of::<[usize; 6]>());
    assert!(size_of::<State>() == 4 * size_of::<u32>());
    assert!(size_of::<Chunk<u64>>() == 2 * size_of::<usize>());
};
