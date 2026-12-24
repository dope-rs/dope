use crate::queue;
use dope_sys::{kernel, ring};
use o3::data::bytes::write;
use std::{marker, mem, num, ops, ptr, slice};

mod full;
mod halves;
mod mails;
mod pool;
pub(super) mod table;

pub use full::Full;
pub use halves::{Half, Recv, Send};
pub use mails::{Inbox, Packet, Step, Torn};
pub use pool::Pool;

impl<'d, F: queue::Field> queue::Lane<'d, F, Page<'d>> {
    pub fn reveal(&self, front: Half<'d, (), Send>) -> Half<'d, F, Send> {
        self.check::<true>(&front);
        Half {
            side: front.side,
            field: marker::PhantomData,
        }
    }
}

/// memory for pages of one size
pub struct Room {
    memory: ring::raw::Memory,
    count: num::NonZeroU32,
    size: num::NonZeroU32,
}

/// its pages, one after the other
pub struct Pages<'d> {
    bytes: &'d mut [u8],
    size: num::NonZeroU32,
}

/// a buffer read at the front and written at the end
pub struct Page<'d> {
    bytes: ptr::NonNull<u8>,
    size: u32,
    start: u32,
    cut: u32,
    end: u32,
    pub owner: u32,
    room: marker::PhantomData<&'d mut [u8]>,
}

/// the unread bytes
pub struct Input<'a> {
    bytes: &'a mut [u8],
    start: &'a mut u32,
}

/// the free part of a buffer, and its end, which moves as it is written
pub struct Space<'a> {
    pub(in crate::queue::sealed) place: ptr::NonNull<u8>,
    pub(in crate::queue::sealed) size: u32,
    pub(in crate::queue::sealed) end: &'a mut u32,
}

const OUT: u32 = u32::MAX;

#[cold]
fn excess(count: usize, room: usize) -> ! {
    kernel::raw::Native::invalid(format_args!("page {count} of {room}"))
}

#[cold]
fn ungiven() -> ! {
    kernel::raw::Native::invalid(format_args!("page was not given"))
}

#[inline]
fn fit(count: usize, room: usize) -> u32 {
    if count > room {
        excess(count, room);
    }
    count as u32
}

fn headers(count: usize) -> usize {
    (count * size_of::<Page<'_>>()).next_multiple_of(4096)
}

impl Room {
    pub fn new(count: num::NonZeroU32, size: num::NonZeroU32) -> Result<Self, kernel::Error> {
        let rows = count.get() as usize;
        let bytes = match size.get() {
            OUT => usize::MAX,
            size => rows * size as usize,
        };
        let memory = ring::raw::Memory::reserve(headers(rows).saturating_add(bytes))?;
        Ok(Self {
            memory,
            count,
            size,
        })
    }

    fn split(&mut self) -> (&mut [mem::MaybeUninit<Page<'_>>], Pages<'_>) {
        let count = self.count.get() as usize;
        let size = self.size;
        let base = self.memory.base().as_ptr();
        // SAFETY: the mapping holds `count` headers and then `count * size` bytes, borrowed through `&mut self`
        unsafe {
            let rows = slice::from_raw_parts_mut(base.cast(), count);
            let bytes =
                slice::from_raw_parts_mut(base.add(headers(count)), count * size.get() as usize);
            (rows, Pages { bytes, size })
        }
    }

    pub fn pages(&mut self) -> Pages<'_> {
        self.split().1
    }

    pub fn bytes(&mut self) -> &mut [u8] {
        self.split().1.bytes
    }

    pub fn lane<'d, F: queue::Field>(
        &'d mut self,
        lease: queue::Lease<'d, F>,
    ) -> (
        queue::Lane<'d, F, Page<'d>>,
        queue::Loans<'d, F, Page<'d>, Pages<'d>>,
    ) {
        let (rows, pages) = self.split();
        lease.lane(rows, pages)
    }
}

impl<'d> Iterator for Pages<'d> {
    type Item = Page<'d>;

    fn next(&mut self) -> Option<Self::Item> {
        let size = self.size;
        let bytes = self.bytes.split_off_mut(..size.get() as usize)?;
        Some(Page {
            bytes: ptr::NonNull::from(bytes).cast(),
            size: size.get(),
            start: 0,
            cut: 0,
            end: 0,
            owner: 0,
            room: marker::PhantomData,
        })
    }
}

impl<'d> Page<'d> {
    fn trade(&mut self, other: &'d mut [u8]) -> &'d mut [u8] {
        use std::mem::replace;
        let size = fit(other.len(), OUT as usize - 1);
        let bytes = replace(&mut self.bytes, ptr::NonNull::from(other).cast());
        let len = replace(&mut self.size, size);
        self.restart(0);
        // SAFETY: the page points elsewhere now, so its old slice is ours alone for 'd
        unsafe { slice::from_raw_parts_mut(bytes.as_ptr(), len as usize) }
    }

    pub fn swap(&mut self, other: &mut &'d mut [u8]) {
        use std::mem::take;
        if other.is_empty() {
            excess(0, self.size());
        }
        *other = self.trade(take(other));
    }
}

impl<'d, F> queue::Loan<'d, F, Page<'d>> {
    pub fn into_bytes(self) -> &'d mut [u8] {
        self.row.trade(&mut [])
    }
}

impl Page<'_> {
    pub const fn size(&self) -> usize {
        self.size as usize
    }

    pub fn get(&self) -> &[u8] {
        // SAFETY: the page owns this initialized slice, shared for the borrow
        unsafe {
            use std::slice::from_raw_parts;
            from_raw_parts(self.bytes.as_ptr(), self.size())
        }
    }

    pub fn get_mut(&mut self) -> &mut [u8] {
        // SAFETY: the whole page owns this initialized slice, exclusive for the borrow
        unsafe { slice::from_raw_parts_mut(self.bytes.as_ptr(), self.size()) }
    }

    pub(super) fn leave(&mut self) -> *mut [u8] {
        use std::ptr::slice_from_raw_parts_mut;
        self.cut = OUT;
        let first = self.bytes.as_ptr().wrapping_add(self.end as usize);
        slice_from_raw_parts_mut(first, (self.size - self.end) as usize)
    }

    pub(super) fn span(&self) -> *const [u8] {
        use std::ptr::slice_from_raw_parts;
        let first = self.bytes.as_ptr().wrapping_add(self.start as usize);
        slice_from_raw_parts(first, (self.end - self.start) as usize)
    }

    pub fn rest(&self) -> &[u8] {
        // SAFETY: start <= end <= size, and the bytes are initialized and shared for the borrow
        unsafe { &*self.span() }
    }

    pub fn mark(&mut self, span: ops::Range<usize>) {
        let end = fit(span.end, self.size());
        self.start = fit(span.start, span.end);
        self.cut = end;
        self.end = end;
    }

    pub fn input(&mut self) -> Input<'_> {
        halves::Side::whole(self).input()
    }

    #[inline]
    pub fn space(&mut self) -> Space<'_> {
        halves::Side::whole(self).space()
    }

    pub fn push(&mut self, bytes: &[u8]) -> Result<(), queue::Full> {
        self.space().cut(bytes.len())?.copy_from_slice(bytes);
        Ok(())
    }

    #[inline]
    pub fn prepend(&mut self, bytes: &[u8]) -> Result<(), queue::Full> {
        let end = self.start as usize;
        let first = end.checked_sub(bytes.len()).ok_or(queue::Full)?;
        self.get_mut()[first..end].copy_from_slice(bytes);
        self.start = first as u32;
        Ok(())
    }

    pub fn pack(&mut self) -> usize {
        let count = self.end - self.start;
        if self.start != 0 && count != 0 {
            let span = self.start as usize..self.end as usize;
            self.get_mut().copy_within(span, 0);
        }
        self.start = 0;
        self.cut = count;
        self.end = count;
        (self.size - count) as usize
    }

    #[inline]
    pub fn restart(&mut self, base: usize) {
        let base = fit(base, self.size());
        self.start = base;
        self.cut = base;
        self.end = base;
    }
}

impl AsRef<[u8]> for Page<'_> {
    fn as_ref(&self) -> &[u8] {
        self.rest()
    }
}

impl<'a> Input<'a> {
    pub fn rest(self) -> &'a mut [u8] {
        self.bytes
    }

    pub fn get_mut(&mut self) -> &mut [u8] {
        self.bytes
    }

    pub fn at(&self) -> usize {
        *self.start as usize
    }

    #[inline]
    pub fn take(&mut self, count: usize) -> &'a mut [u8] {
        let room = self.bytes.len();
        let Some(part) = self.bytes.split_off_mut(..count) else {
            excess(count, room);
        };
        *self.start += count as u32;
        part
    }
}

impl<'a> Space<'a> {
    /// a place already written up to `end`
    #[inline]
    pub fn new(place: &'a mut [u8], end: &'a mut u32) -> Self {
        let size = fit(place.len(), OUT as usize - 1);
        fit(*end as usize, place.len());
        Self {
            place: ptr::NonNull::from(place).cast(),
            size,
            end,
        }
    }

    /// bytes written so far
    #[inline]
    pub const fn count(&self) -> u32 {
        *self.end
    }

    #[inline]
    pub const fn spare(&self) -> usize {
        (self.size - *self.end) as usize
    }

    #[inline]
    pub const fn lend(&mut self) -> Space<'_> {
        Space {
            place: self.place,
            size: self.size,
            end: self.end,
        }
    }

    /// limits it to the next `count` bytes
    #[inline]
    pub fn most(self, count: usize) -> Self {
        let size = *self.end + count.min(self.spare()) as u32;
        Self { size, ..self }
    }

    /// a place inside the free part, `skip` in and at most `most` long, written up to its own `end`
    #[inline]
    pub fn within(self, skip: usize, most: u32, end: &'a mut u32) -> Self {
        let place = self.rest().get_mut(skip..).unwrap_or_default();
        let place = place.get_mut(..most as usize).unwrap_or_default();
        Self::new(place, end)
    }

    /// takes the next `count` bytes and counts them as written
    #[inline]
    pub const fn cut(&mut self, count: usize) -> Result<&'a mut [u8], queue::Full> {
        if count > self.spare() {
            return Err(queue::Full);
        }
        let at = *self.end as usize;
        *self.end += count as u32;
        // SAFETY: these bytes were free, and the end now lies behind them
        Ok(unsafe { slice::from_raw_parts_mut(self.place.add(at).as_ptr(), count) })
    }

    /// all of `bytes`, or none
    #[inline(always)]
    pub fn put(&mut self, bytes: &[u8]) -> Result<(), queue::Full> {
        self.cut(bytes.len())?.copy_from_slice(bytes);
        Ok(())
    }

    /// as much of `bytes` as fits, and how much that was
    #[inline(always)]
    pub fn pour(&mut self, bytes: &[u8]) -> usize {
        let count = self.spare().min(bytes.len());
        match self.put(&bytes[..count]) {
            Ok(()) => count,
            Err(queue::Full) => 0,
        }
    }

    /// `HEAD` bytes, and behind them at least one and at most `most`
    #[inline]
    pub fn frame<const HEAD: usize>(
        mut self,
        most: usize,
    ) -> Result<(&'a mut [u8; HEAD], &'a mut [u8]), queue::Full> {
        let count = self.spare().saturating_sub(HEAD).min(most);
        if count == 0 {
            return Err(queue::Full);
        }
        let place = self.cut(HEAD + count)?;
        place.split_first_chunk_mut().ok_or(queue::Full)
    }

    /// all free bytes, not counted as written
    #[inline]
    pub const fn rest(self) -> &'a mut [u8] {
        self.parts().0
    }

    /// a text writer on the free part; it counts when finished
    #[inline]
    pub const fn text(self) -> write::Spill<'a> {
        let (rest, end) = self.parts();
        write::Spill::over(rest, end)
    }

    /// a window on the free part; it counts when kept
    #[inline]
    pub const fn window(self) -> write::Window<'a> {
        let (rest, end) = self.parts();
        write::Window::over(rest, end)
    }

    /// counts `count` bytes that the kernel wrote
    #[inline]
    pub fn land(self, count: usize) {
        let (rest, end) = self.parts();
        *end += fit(count, rest.len());
    }

    const fn parts(self) -> (&'a mut [u8], &'a mut u32) {
        let count = self.spare();
        // SAFETY: the bytes from `end` on are initialized and belong to this space alone
        let rest = unsafe {
            let first = self.place.add(*self.end as usize);
            slice::from_raw_parts_mut(first.as_ptr(), count)
        };
        (rest, self.end)
    }
}

const _: () = assert!(size_of::<Page<'_>>() == 32);
