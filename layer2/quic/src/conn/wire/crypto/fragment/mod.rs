use std::{borrow::BorrowMut, mem::MaybeUninit, ops};

use o3::{
    alloc::{self, tail},
    depot::array::Len,
};

use crate::{conn, wire::ranges};

mod sealed;

pub(in crate::conn::wire) const MAX: usize = 64 * 1024;

#[derive(Clone, Copy)]
pub(in crate::conn::wire) struct Span {
    start: u32,
    end: u32,
}

type Slots = [MaybeUninit<Span>; ranges::MAX];

#[derive(Clone, Copy)]
pub(in crate::conn::wire) struct Insert {
    input: Span,
    merged: Span,
    first: u16,
    tail: u16,
    after: Len<{ ranges::MAX }>,
}

pub(in crate::conn::wire) struct Index<S> {
    base: u64,
    count: Len<{ ranges::MAX }>,
    slots: S,
}

pub(in crate::conn::wire) struct Fragment {
    workspace: tail::raw::Block<Index<Slots>, MaybeUninit<u8>>,
}

impl Span {
    fn range(self) -> ops::Range<usize> {
        self.start as usize..self.end as usize
    }
}

impl Insert {
    fn copy(
        &self,
        target: &mut [MaybeUninit<u8>],
        body: &[u8],
        start: u32,
        end: u32,
    ) -> Result<(), conn::Error> {
        let at = self.input.start;
        let begin = start
            .checked_sub(at)
            .ok_or(conn::Error::CryptoBufferExceeded)?;
        let limit = end
            .checked_sub(at)
            .ok_or(conn::Error::CryptoBufferExceeded)?;
        let source = body
            .get(begin as usize..limit as usize)
            .ok_or(conn::Error::CryptoBufferExceeded)?;
        let dest = target
            .get_mut(start as usize..end as usize)
            .ok_or(conn::Error::CryptoBufferExceeded)?;
        dest.write_copy_of_slice(source);
        Ok(())
    }

    fn write(
        &self,
        covered: &[Span],
        target: &mut [MaybeUninit<u8>],
        body: &[u8],
    ) -> Result<(), conn::Error> {
        let mut cursor = self.merged.start;
        for prior in covered {
            let end = prior.start.min(self.merged.end);
            if cursor < end {
                self.copy(target, body, cursor, end)?;
            }
            cursor = cursor.max(prior.end);
            if cursor >= self.merged.end {
                return Ok(());
            }
        }
        if cursor < self.merged.end {
            self.copy(target, body, cursor, self.merged.end)?;
        }
        Ok(())
    }
}

impl<S: BorrowMut<Slots>> Index<S> {
    pub(in crate::conn::wire) fn new(base: u64, slots: S) -> Self {
        Self {
            base,
            count: Len::ZERO,
            slots,
        }
    }

    fn apply(&mut self, insert: Insert) {
        let slots = self.slots.borrow_mut();
        let first = usize::from(insert.first);
        let tail = usize::from(insert.tail);
        if tail != first + 1 {
            slots.copy_within(tail..self.count.get(), first + 1);
        }
        slots[first].write(insert.merged);
        self.count = insert.after;
    }

    pub(in crate::conn::wire) fn is_empty(&self) -> bool {
        self.count.is_empty()
    }

    pub(in crate::conn::wire) fn reset(&mut self, base: u64) {
        self.base = base;
        self.count = Len::ZERO;
    }

    pub(in crate::conn::wire) fn consume(&mut self, next: u64) -> Result<(), conn::Error> {
        let len = self.count.get();
        if len <= 1 {
            self.reset(next);
            return Ok(());
        }
        self.slots.borrow_mut().copy_within(1..len, 0);
        let Ok(count) = Len::try_from(len - 1) else {
            return Err(conn::Error::CryptoBufferExceeded);
        };
        self.count = count;
        Ok(())
    }

    pub(in crate::conn::wire) fn front_len(&self, offset: u64) -> Result<Option<u64>, conn::Error> {
        let position = offset
            .checked_sub(self.base)
            .ok_or(conn::Error::CryptoBufferExceeded)?;
        if position > MAX as u64 {
            return Err(conn::Error::CryptoBufferExceeded);
        }
        Ok(sealed::active(self)
            .first()
            .filter(|span| u64::from(span.start) == position)
            .map(|span| u64::from(span.end - span.start)))
    }

    pub(in crate::conn::wire) fn stage(
        &mut self,
        offset: u64,
        len: usize,
    ) -> Result<Insert, conn::Error> {
        let start = offset
            .checked_sub(self.base)
            .ok_or(conn::Error::CryptoBufferExceeded)?;
        let end = start
            .checked_add(len as u64)
            .filter(|end| *end <= MAX as u64)
            .ok_or(conn::Error::CryptoBufferExceeded)?;
        let input = Span {
            start: start as u32,
            end: end as u32,
        };
        let active = sealed::active(self);
        let first = active.partition_point(|span| span.end < input.start);
        let mut merged = input;
        let mut tail = first;
        for prior in &active[first..] {
            if prior.start > merged.end {
                break;
            }
            merged.start = merged.start.min(prior.start);
            merged.end = merged.end.max(prior.end);
            tail += 1;
        }
        let after = active.len() - (tail - first) + 1;
        let Ok(after) = Len::try_from(after) else {
            return Err(conn::Error::CryptoBufferExceeded);
        };
        let insert = Insert {
            input,
            merged,
            first: first as u16,
            tail: tail as u16,
            after,
        };
        self.apply(insert);
        Ok(insert)
    }
}

impl Fragment {
    pub(in crate::conn::wire) fn try_new(base: u64) -> Result<Self, alloc::Exhausted> {
        let plan = tail::Plan::<Index<Slots>, u8>::fixed::<MAX>();
        Ok(Self {
            workspace: plan
                .try_allocate()?
                .init(Index::new(base, [MaybeUninit::uninit(); ranges::MAX])),
        })
    }

    pub(in crate::conn::wire) fn consume(&mut self, next: u64) -> Result<(), conn::Error> {
        self.workspace.header_mut().consume(next)
    }

    pub(in crate::conn::wire) fn shadow<'a>(&self, slots: &'a mut Slots) -> Index<&'a mut Slots> {
        let index = tail::raw::View::new(&self.workspace).header();
        index
            .count
            .prefix_mut(slots)
            .copy_from_slice(index.count.prefix(&index.slots));
        Index {
            base: index.base,
            count: index.count,
            slots,
        }
    }

    pub(in crate::conn::wire) fn apply(
        &mut self,
        edit: Insert,
        body: &[u8],
    ) -> Result<(), conn::Error> {
        let (index, data) = self.workspace.parts_mut();
        let before = edit.after.get() - 1 + usize::from(edit.tail - edit.first);
        if index.count.get() != before {
            return Err(conn::Error::CryptoBufferExceeded);
        }
        let covered = sealed::active(index)
            .get(usize::from(edit.first)..usize::from(edit.tail))
            .ok_or(conn::Error::CryptoBufferExceeded)?;
        edit.write(covered, data, body)?;
        index.apply(edit);
        Ok(())
    }

    pub(in crate::conn::wire) fn front(&self) -> Result<&[u8], conn::Error> {
        sealed::front(self).ok_or(conn::Error::CryptoBufferExceeded)
    }
}

const _: () = assert!(ranges::MAX <= u16::MAX as usize);
const _: () =
    assert!(size_of::<Index<Slots>>() == 2 * size_of::<u64>() + ranges::MAX * size_of::<Span>());
const _: () = assert!(size_of::<Fragment>() == size_of::<usize>());
const _: () = assert!(size_of::<Insert>() == 3 * size_of::<u64>());
const _: () = assert!(
    tail::Plan::<Index<Slots>, u8>::fixed::<MAX>().size()
        == size_of::<Index<Slots>>() + size_of::<usize>() + MAX
);
