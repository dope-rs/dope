use std::{mem, num, ptr, sync::atomic};

use dope_sys::{
    io::Close,
    memory::{Context as _, Receive},
    ring::cqe::flags::Buffer,
};

use o3::mem::slot;

use crate::reactor::{
    buffers::{self, cleanup::Create},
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

struct Index(u16);

unsafe impl slot::raw::Records<{ mem::offset_of!(Entry, tail) }> for mappings::Buffer<Entry> {
    type Record = Entry;
    type Key = Index;

    fn record(&mut self, key: Index) -> (ptr::NonNull<Entry>, usize) {
        (self.base(), usize::from(key.0))
    }
}

#[derive(Debug)]
pub struct Producer {
    entries: mappings::Buffer<Entry>,
    base: *const u8,
    pub(in crate::reactor::buffers) layout: Receive,
    mask: num::NonZero<u16>,
    tail: u16,
    published: u16,
}

impl Producer {
    pub(crate) fn try_new(context: &buffers::Context) -> Result<Self, Create> {
        let base = context.0.mapping().as_ptr();
        let layout = context.layout();
        let tail = layout.slots.nonzero().get();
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

    pub(crate) fn flush(&mut self) {
        if self.tail == self.published {
            return;
        }
        self.publish(self.tail);
        self.published = self.tail;
    }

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
        let entry = slot::raw::Field::new(&mut self.entries, Index(index));
        let (addr, rest) = entry.split::<{ mem::offset_of!(Entry, len) }>();
        let (len, id) = rest.split::<{ mem::offset_of!(Entry, bid) }>();
        let stride = self.layout.width.nonzero();
        if FRESH {
            len.write(stride.get());
        }
        if let Some(bid) = slot {
            addr.write(bid.address(self.base, stride) as u64);
            id.write(bid);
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

impl Close for Producer {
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
