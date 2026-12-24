use crate::{
    kernel,
    ring::{self, soft},
};
use std::{cell, ptr};

/// the reading side of a provided-buffer ring
pub struct Reader {
    memory: ring::raw::Memory,
    mask: u16,
    head: u16,
}

impl Reader {
    pub fn reserve(depth: ring::Depth) -> Result<Self, kernel::Error> {
        Ok(Self {
            memory: ring::raw::Memory::reserve(depth.bytes::<ring::raw::Buf>())?,
            mask: depth.mask() as u16,
            head: 0,
        })
    }

    pub const fn base(&self) -> ptr::NonNull<ring::raw::Buf> {
        self.memory.base().cast()
    }

    /// whether it has exactly this many rows
    pub const fn fits(&self, depth: ring::Depth) -> bool {
        self.memory.fits(depth.bytes::<ring::raw::Buf>())
    }

    fn rows(&self) -> &[cell::Cell<ring::raw::Buf>] {
        let count = usize::from(self.mask) + 1;
        // SAFETY: the mapping holds `count` rows, valid for any bits, used by one thread
        unsafe {
            use std::slice::from_raw_parts;
            from_raw_parts(self.base().cast().as_ptr(), count)
        }
    }

    pub fn tail(&self) -> u16 {
        self.rows()[0].get().tail
    }

    /// empties a table that nobody writes any more
    pub fn reset(&mut self) {
        let row = ring::raw::Buf {
            address: 0,
            length: 0,
            id: 0,
            tail: 0,
        };
        self.head = 0;
        self.rows()[0].set(row);
    }

    /// the next buffer, cut to `most` bytes unless that is zero
    pub fn pick(&mut self, most: u32) -> Option<soft::Page<'_>> {
        use crate::ring::raw::BUFFER;
        use std::ptr::{slice_from_raw_parts_mut, with_exposed_provenance_mut};
        if self.head == self.tail() {
            return None;
        }
        let row = self.rows()[usize::from(self.head & self.mask)].get();
        let count = if most == 0 {
            row.length
        } else {
            most.min(row.length)
        };
        let room = with_exposed_provenance_mut(row.address as usize);
        let room = slice_from_raw_parts_mut(room, count as usize);
        // SAFETY: a published row lends its bytes until its buffer comes back
        let room = unsafe { room.as_mut() }.unwrap_or_default();
        Some(soft::Page {
            room,
            flags: BUFFER | u32::from(row.id) << u16::BITS,
            head: &mut self.head,
        })
    }
}
