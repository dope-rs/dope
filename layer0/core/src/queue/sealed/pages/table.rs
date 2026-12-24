use crate::queue;
use dope_sys::{kernel, ring};
use std::{cell, sync::atomic};

#[repr(C)]
struct Row {
    address: cell::Cell<u64>,
    length: cell::Cell<u32>,
    id: cell::Cell<u16>,
    tail: atomic::AtomicU16,
}

const _: () = {
    use dope_sys::ring::raw::Buf;
    use std::mem::offset_of;
    assert!(size_of::<Row>() == size_of::<Buf>() && align_of::<Row>() == align_of::<Buf>());
    assert!(offset_of!(Row, tail) == offset_of!(Buf, tail));
};

pub(in crate::queue::sealed) struct Table<'d, const N: usize> {
    rows: &'d [Row; N],
    tail: u16,
}

impl<'d, const N: usize> Table<'d, N> {
    pub(in crate::queue::sealed) fn open<K: ring::raw::Kernel>(
        ring: &mut queue::Ring<'d, K>,
        group: u8,
    ) -> Result<Self, kernel::Error> {
        use dope_sys::ring::Depth;
        const { assert!(N <= 1 << 15) }
        let base = ring.provide(group, Depth::fixed::<N>())?;
        // SAFETY: the ring retains N initialized ABI rows for this group throughout the mounted region
        let rows = unsafe { base.cast().as_ref() };
        Ok(Self { rows, tail: 0 })
    }

    pub(in crate::queue::sealed) fn put(&mut self, bytes: &'d mut [u8], id: u16) {
        let row = &self.rows[usize::from(self.tail) & (N - 1)];
        row.address
            .set(bytes.as_mut_ptr().expose_provenance() as u64);
        row.length.set(bytes.len() as u32);
        row.id.set(id);
        self.tail = self.tail.wrapping_add(1);
    }

    pub(in crate::queue::sealed) fn publish(&self) {
        use std::sync::atomic::Ordering;
        self.rows[0].tail.store(self.tail, Ordering::Release);
    }
}
