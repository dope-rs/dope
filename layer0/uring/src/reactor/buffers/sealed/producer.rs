use std::{mem, num, sync::atomic};

use dope_sys::{
    io::Close,
    memory::{
        Context as _,
        buffer::{Receive, provided},
    },
    ring::cqe::flags::Buffer,
};

use crate::reactor::{
    buffers::{self, cleanup::Open},
    mappings, ring,
};

#[repr(C)]
#[derive(Debug)]
struct Entry {
    addr: u64,
    len: u32,
    bid: Buffer,
    tail: u16,
}

#[derive(Debug)]
pub struct Producer<L: Receive> {
    entries: mappings::Buffer<Entry>,
    base: *const u8,
    layout: L,
    mask: num::NonZero<u16>,
    tail: u16,
    published: u16,
}

impl<L: Receive> provided::Producer for Producer<L> {
    type Layout = L;
    type Context = buffers::Context<L>;
    type Error = Open<L>;

    fn new(context: &Self::Context) -> Result<Self, Self::Error> {
        let base = context.0.mapping().as_ptr();
        let layout = context.layout();
        let tail = layout.entries().get();
        let ring = tail.next_power_of_two();
        let entries = mappings::Buffer::<Entry>::allocate(usize::from(ring))?;
        let mut producer = Self {
            entries,
            base,
            layout,
            mask: num::NonZero::<u16>::MIN | (ring - 1),
            tail,
            published: tail,
        };
        for index in 0..tail {
            producer.write::<true>(index, Some(Buffer(index)));
        }
        for index in tail..ring {
            producer.write::<true>(index, None);
        }
        producer.publish(tail);
        Ok(producer)
    }

    fn flush(&mut self) {
        if self.tail == self.published {
            return;
        }
        self.publish(self.tail);
        self.published = self.tail;
    }

    fn layout(&self) -> L {
        self.layout
    }
}

impl<L: Receive> Producer<L> {
    pub(in crate::reactor) fn into_region(self) -> mappings::Region {
        self.entries.into_region()
    }

    pub(crate) fn registration(&self, group: u16) -> ring::ffi::Buffers {
        ring::ffi::Buffers {
            ring_address: self.entries.as_ptr() as u64,
            ring_entries: u32::from(self.mask.get()) + 1,
            group,
            flags: 0,
            reserved: [0; 3],
        }
    }

    fn write<const FRESH: bool>(&mut self, index: u16, slot: Option<Buffer>) {
        let entry = self.entries.as_mut_ptr().wrapping_add(usize::from(index));
        let stride = self.layout.capacity();
        unsafe {
            if FRESH {
                (&raw mut (*entry).len).write(stride.get());
            }
            if let Some(bid) = slot {
                (&raw mut (*entry).addr).write(bid.address(self.base, stride) as u64);
                (&raw mut (*entry).bid).write(bid);
            }
        }
    }

    pub(in crate::reactor::buffers) fn defer(&mut self, bid: Buffer) {
        self.write::<false>(self.tail & self.mask.get(), Some(bid));
        self.tail = self.tail.wrapping_add(1);
    }

    fn publish(&self, value: u16) {
        // SAFETY: the nonempty ring's first tail has AtomicU16 size/alignment.
        unsafe {
            use atomic::{AtomicU16, Ordering};

            let entry = self.entries.as_ptr().cast_mut();
            AtomicU16::from_ptr(&raw mut (*entry).tail).store(value, Ordering::Release);
        }
    }
}

impl<L: Receive> Close for Producer<L> {
    type State = <mappings::Region as Close>::State;

    fn try_close(self) -> Result<(), Self::State> {
        self.entries.try_close()
    }
}

const _: () = {
    assert!(mem::size_of::<Entry>() == 16);
    assert!(mem::align_of::<Entry>() == 8);
    assert!(mem::offset_of!(Entry, addr) == 0);
    assert!(mem::offset_of!(Entry, len) == 8);
    assert!(mem::offset_of!(Entry, bid) == 12);
    assert!(mem::offset_of!(Entry, tail) == 14);
    assert!(mem::size_of::<atomic::AtomicU16>() == mem::size_of::<u16>());
    assert!(mem::align_of::<atomic::AtomicU16>() == mem::align_of::<u16>());
};
