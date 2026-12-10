use core::{mem, num::NonZero};
use std::{io, slice};

use dope_sys::io::socket::msg::{Header, Iovec};
use o3::{base::marker::ThreadBound, buffer, depot::array};

use crate::io::transfer;

/// Address-stable storage for a send's header and positive native extents.
pub struct Storage<const N: usize> {
    extents: [mem::MaybeUninit<Iovec>; N],
    header: mem::MaybeUninit<Header>,
}

impl<const N: usize> Default for Storage<N> {
    fn default() -> Self {
        Self {
            extents: [mem::MaybeUninit::uninit(); N],
            header: mem::MaybeUninit::uninit(),
        }
    }
}

impl<const N: usize> Storage<N> {
    pub fn insert<const MAX: usize>(
        &mut self,
        slot: array::Vacancy<N>,
        chunk: buffer::raw::Chunk<'_, MAX>,
    ) -> array::Len<N> {
        slot.get_mut(&mut self.extents)
            .write(Iovec::from_slice(chunk.bytes()));
        slot.commit()
    }

    /// # Safety
    /// The prefix is initialized, sums to `bytes`, and references immutable bytes fixed for the borrow.
    pub unsafe fn retain(
        &mut self,
        count: array::Len<N>,
        bytes: transfer::Len,
    ) -> super::Vectored<'_, N> {
        const { assert!(N <= super::MAX_IOVECS) };
        // SAFETY: insert installs only positive extents with the Unix IoSlice ABI.
        // The caller retains the initialized prefix and its bytes for this borrow.
        let slices = unsafe { slice::from_raw_parts(self.extents.as_ptr().cast(), count.get()) };
        super::Vectored {
            header: &mut self.header,
            slices,
            bytes,
        }
    }
}

#[derive(Clone, Copy)]
pub struct Cursor<'a, const N: usize = { super::MAX_IOVECS }> {
    slices: &'a [io::IoSlice<'a>],
    local: u32,
    remaining: transfer::Len,
    _thread: ThreadBound,
}

impl<'a, const N: usize> Cursor<'a, N> {
    fn consume(&mut self, bytes: transfer::Len) {
        self.remaining = self.remaining.abs_diff(bytes);
        if self.remaining.is_zero() {
            self.slices = &[];
            self.local = 0;
            return;
        }
        let mut offset = self.local as usize + bytes.into_raw();
        while offset != 0 {
            // SAFETY: the nonempty remainder lies after this admitted offset.
            let (head, rest) = unsafe { self.slices.split_at_unchecked(1) };
            let len = head[0].len();
            if offset < len {
                break;
            }
            offset -= len;
            self.slices = rest;
        }
        self.local = offset as u32;
    }

    pub fn write(
        &mut self,
        limit: transfer::Len,
        writer: &mut impl io::Write,
    ) -> io::Result<transfer::Len> {
        let offered = self.remaining.min(limit);
        if offered.is_zero() {
            return writer
                .write_vectored(&[])
                .map(|_written| transfer::Len::ZERO);
        }
        let mut end = *self;
        end.consume(offered);
        let count = self.slices.len() - end.slices.len() + usize::from(end.local != 0);
        // SAFETY: the end cursor bounds this positive offer within the retained graph.
        let slices = unsafe { self.slices.get_unchecked(..count) };
        let mut scratch = [mem::MaybeUninit::uninit(); N];
        let slices = if self.local == 0 && end.local == 0 {
            slices
        } else {
            // SAFETY: the offer spans 1..=N extents. The admitted offsets clip
            // the two endpoints; the descriptors strictly between them stay whole.
            unsafe {
                let last = count - 1;
                let tail = slices.get_unchecked(last);
                let tail_len = if end.local == 0 {
                    tail.len()
                } else {
                    end.local as usize
                };
                let tail = tail.get_unchecked(..tail_len);
                let out = scratch.get_unchecked_mut(..count);
                let tail = if last == 0 {
                    tail.get_unchecked(self.local as usize..)
                } else {
                    let head = slices.get_unchecked(0).get_unchecked(self.local as usize..);
                    out.get_unchecked_mut(0).write(io::IoSlice::new(head));
                    if last > 1 {
                        out.get_unchecked_mut(1..last)
                            .write_copy_of_slice(slices.get_unchecked(1..last));
                    }
                    tail
                };
                out.get_unchecked_mut(last).write(io::IoSlice::new(tail));
                out.assume_init_ref()
            }
        };
        let written = writer.write_vectored(slices)?;
        if written >= offered.into_raw() {
            *self = end;
            Ok(offered)
        } else {
            let accepted = transfer::Len::prefix(written, offered);
            if written != 0 {
                self.consume(accepted);
            }
            Ok(accepted)
        }
    }
}

// SAFETY: retained construction proves the iovec graph's exact byte sum and
// stable backing for 'a; cursor transitions emit each capped prefix once.
unsafe impl<'a: 'b, 'b, const N: usize> buffer::raw::Scatter<'b> for Cursor<'a, N> {
    fn remaining(&self) -> usize {
        self.remaining.into_raw()
    }

    unsafe fn advance<const MAX: usize>(
        &mut self,
        cap: NonZero<usize>,
    ) -> buffer::raw::Chunk<'b, MAX> {
        // SAFETY: cap is positive, each retained slice is nonempty and local
        // lies inside the first one. The original descriptor borrow lasts for 'a.
        let (head, rest) = unsafe { self.slices.split_at_unchecked(1) };
        let bytes = unsafe { head[0].get_unchecked(self.local as usize..) };
        let len = bytes.len().min(cap.get());
        self.remaining = self
            .remaining
            .abs_diff(transfer::Len::prefix(len, self.remaining));
        if len == bytes.len() {
            self.slices = rest;
            self.local = 0;
        } else {
            self.local += len as u32;
        }
        // SAFETY: len is nonzero, at most cap <= MAX, and inside this slice.
        unsafe { buffer::raw::Chunk::new(bytes.get_unchecked(..len)) }
    }
}

// SAFETY: each cursor starts at the beginning of the graph with its exact retained total.
unsafe impl<'a, const N: usize> buffer::raw::Chunks for super::Vectored<'a, N> {
    type Cursor<'data>
        = Cursor<'a, N>
    where
        Self: 'data;

    fn len(&self) -> usize {
        self.bytes().into_raw()
    }

    fn chunks(&self) -> Self::Cursor<'_> {
        Cursor {
            slices: self.slices,
            local: 0,
            remaining: self.bytes(),
            _thread: ThreadBound::NEW,
        }
    }

    fn cursor(&self, offset: usize) -> Option<Self::Cursor<'_>> {
        if offset > self.len() {
            return None;
        }
        let mut cursor = self.chunks();
        cursor.consume(transfer::Len::prefix(offset, self.bytes()));
        Some(cursor)
    }
}

const _: () = {
    let state = mem::size_of::<&[io::IoSlice<'_>]>() + 2 * mem::size_of::<u32>();
    let align = mem::align_of::<Cursor<'_>>();
    let exact = state.div_ceil(align) * align;
    assert!(mem::size_of::<Cursor<'_>>() == exact);
};
