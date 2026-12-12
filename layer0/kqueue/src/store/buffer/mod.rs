mod sealed;

use crate::Unsupported;
use dope_sys::memory;
use o3::{
    alloc::{self, VecExt as _},
    base::num::bounded,
    buffer::{self, bytes::bounded::MAX},
};
pub(crate) use sealed::context::Context;
pub(crate) use sealed::lease::Lease;

type Count = bounded::raw::U32<0, { MAX as u32 }>;

pub struct ReceivePool<L> {
    bytes: Vec<u8>,
    free: Vec<u16>,
    layout: L,
}

impl<L: memory::raw::Layout> ReceivePool<L> {
    pub(crate) fn try_new(layout: L) -> Result<(Self, Context<L>), alloc::Error> {
        let entries = layout.entries().get();
        let len = usize::from(entries) * layout.capacity().get() as usize;
        let mut bytes = Vec::try_new(len)?;
        bytes.resize(len, 0);
        let mut free = Vec::try_new(usize::from(entries))?;
        free.extend((0..entries).rev());
        let context = Context::new(layout, bytes.as_mut_ptr());
        Ok((
            Self {
                bytes,
                free,
                layout,
            },
            context,
        ))
    }

    pub(crate) fn has_free(&self) -> bool {
        !self.free.is_empty()
    }

    pub(crate) fn take(&mut self) -> Option<Lease<'_, L>> {
        let bid = self.free.pop()?;
        Some(Lease::new(self, bid))
    }

    pub(crate) fn release(&mut self, buffer: Buffer) {
        self.free.push(buffer.bid);
    }
}

impl dope_sys::Buffer for Unsupported {
    fn output(&mut self) -> buffer::raw::Output<'_> {
        match *self {}
    }

    fn len(&self) -> usize {
        match *self {}
    }
}

pub struct Buffer {
    bid: u16,
    len: Count,
}

impl Buffer {
    pub(crate) fn bid(&self) -> u16 {
        self.bid
    }

    pub(crate) fn len(&self) -> Count {
        self.len
    }
}
