use crate::store::buffer::{Buffer, Count, ReceivePool};
use dope_sys::{memory, ring::cqe::flags};
use std::{num, slice};

pub(crate) struct Lease<'a, L> {
    pool: &'a mut ReceivePool<L>,
    bid: u16,
}

impl<'a, L: memory::raw::Layout> Lease<'a, L> {
    pub(in crate::store::buffer) fn new(pool: &'a mut ReceivePool<L>, bid: u16) -> Self {
        Self { pool, bid }
    }

    pub(crate) fn as_mut_slice(&mut self) -> &mut [u8] {
        let capacity = self.pool.layout.capacity();
        let start = flags::Buffer(self.bid).address(self.pool.bytes.as_mut_ptr(), capacity);
        unsafe { slice::from_raw_parts_mut(start, capacity.get() as usize) }
    }

    pub(crate) fn complete(self, len: num::NonZero<usize>) -> Buffer {
        Buffer {
            bid: self.bid,
            len: Count::clamp(len.get()),
        }
    }

    pub(crate) fn cancel(self) {
        self.pool.free.push(self.bid);
    }

    pub(crate) unsafe fn recycle(pool: &mut ReceivePool<L>, bid: u16) {
        pool.free.push(bid);
    }
}
