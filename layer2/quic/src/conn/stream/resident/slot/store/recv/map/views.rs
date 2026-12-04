use crate::{
    conn::stream::resident::slot::store::recv::{self, map},
    errors::detail,
    stream,
    wire::{
        frame,
        ranges::{self, inserts, plan},
        varint::VarInt,
    },
};
use o3::alloc;
use o3::depot;
use o3::depot::arena::linked;
use o3::depot::capacity;
use std::{mem, ops};

pub trait Destination<B: stream::Recv> {
    type Output;
    const EMPTY: Self::Output;
    fn transfer(self, buffer: Write<'_, '_, B>) -> (Self::Output, u64);
}

impl<B: stream::Recv> Destination<B> for &mut Vec<u8> {
    type Output = Result<usize, stream::Capacity>;
    const EMPTY: Self::Output = Ok(0);

    fn transfer(self, mut buffer: Write<'_, '_, B>) -> (Self::Output, u64) {
        let value = buffer.read(self);
        let free = value.as_ref().copied().unwrap_or(0) as u64;
        (value, free)
    }
}

impl<B: stream::Recv> Destination<B> for () {
    type Output = Option<B>;
    const EMPTY: Self::Output = None;

    fn transfer(self, mut buffer: Write<'_, '_, B>) -> (Self::Output, u64) {
        match buffer.read_buffer() {
            Some((buffer, count)) => (Some(buffer), count as u64),
            None => (None, 0),
        }
    }
}

pub struct Write<'a, 'b, B: stream::Recv> {
    pub(in crate::conn::stream::resident::slot::store::recv::map) entry: &'b mut recv::Entry<B>,
    pub(in crate::conn::stream::resident::slot::store::recv::map) arena:
        &'a depot::raw::Arena<map::Node<B>, map::Tag>,
}

impl<'a, 'b, B: stream::Recv> Write<'a, 'b, B> {
    pub(in crate::conn::stream::resident::slot::store::recv::map) fn apply<'body>(
        &mut self,
        prepared: recv::Prepared<'body, B>,
        reserve: &mut linked::raw::Reserve<
            map::Node<B>,
            &'a linked::raw::Store<map::Node<B>>,
            map::Tag,
        >,
    ) where
        B: 'a,
    {
        self.append(prepared.ranges, reserve);
        self.entry.state.record(prepared.end, frame::Boundary::More);
        if let Some(end) = prepared.final_size {
            self.entry.state.record(end, frame::Boundary::End);
        }
    }

    pub(in crate::conn::stream::resident::slot::store::recv::map) fn clear(&mut self) {
        while unsafe { self.arena.pop_front(&mut self.entry.buffer.head) }.is_some() {}
        self.entry.buffer.ranges = 0;
        <B::Ready as map::raw::Queue<B>>::clear(self);
    }

    pub(in crate::conn) fn read(&mut self, dst: &mut Vec<u8>) -> Result<usize, stream::Capacity> {
        let count = <B::Ready as map::raw::Queue<B>>::read_into(self, dst)?;
        self.entry.state.deliver(count);
        Ok(count)
    }

    pub(in crate::conn) fn read_buffer(&mut self) -> Option<(B, usize)> {
        let bytes = <B::Ready as map::raw::Queue<B>>::pop_front(self)?;
        let count = bytes.as_ref().len();
        self.entry.state.deliver(count);
        Some((bytes, count))
    }

    fn append<'body>(
        &mut self,
        prepared: plan::Prepared<'body, B>,
        reserve: &mut linked::raw::Reserve<
            map::Node<B>,
            &'a linked::raw::Store<map::Node<B>>,
            map::Tag,
        >,
    ) where
        B: 'a,
    {
        match prepared {
            plan::Prepared::Empty => {}
            plan::Prepared::One(piece) => self.piece(piece, reserve),
            plan::Prepared::Many(pieces) => {
                for piece in pieces {
                    self.piece(piece, reserve);
                }
            }
        }
    }

    fn piece<'body>(
        &mut self,
        piece: plan::Piece<'body, B>,
        reserve: &mut linked::raw::Reserve<
            map::Node<B>,
            &'a linked::raw::Store<map::Node<B>>,
            map::Tag,
        >,
    ) where
        B: 'a,
    {
        match piece {
            plan::Piece::Ready { part, bytes } => {
                let end = part.end();
                <B::Ready as map::raw::Queue<B>>::append(self, bytes, reserve);
                self.entry.buffer.next = end;
                self.drain(reserve);
            }
            plan::Piece::Gap { part, bytes } => {
                let start = part.start();
                let buffer = &mut self.entry.buffer;
                let mut cursor = unsafe { self.arena.cursor(&mut buffer.head) };
                while cursor.current().is_some_and(|node| node.start < start) {
                    cursor.advance();
                }
                unsafe {
                    linked::raw::Cursor::insert(depot::raw::Proof::new((
                        &mut cursor,
                        linked::raw::Reserve::claim(
                            depot::raw::Proof::new(&mut *reserve),
                            map::Node::piece(part, bytes),
                        ),
                    )))
                };
                buffer.ranges += 1;
            }
        }
    }

    fn drain(
        &mut self,
        reserve: &mut linked::raw::Reserve<
            map::Node<B>,
            &'a linked::raw::Store<map::Node<B>>,
            map::Tag,
        >,
    ) where
        B: 'a,
    {
        while let Some(entry) = unsafe { self.arena.front_entry(&mut self.entry.buffer.head) } {
            let start = entry.get().start;
            if start > self.entry.buffer.next {
                break;
            }
            let end = entry.get().end();
            let (node, slot) = entry.take();
            if end > self.entry.buffer.next {
                let skip = (self.entry.buffer.next - start) as usize;
                let bytes = node.bytes.into_suffix(skip);
                <B::Ready as map::raw::Queue<B>>::push_back(self, bytes, slot, reserve);
                self.entry.buffer.next = end;
            } else {
                unsafe {
                    linked::raw::Reserve::recycle(depot::raw::Proof::new((&mut *reserve, slot)))
                };
            }
            self.entry.buffer.ranges -= 1;
        }
    }
}

const _: () =
    assert!(mem::size_of::<Write<'static, 'static, Vec<u8>>>() == 2 * mem::size_of::<usize>());

pub(in crate::conn) struct Input<'a, 'b, 'c, 'body, B: stream::Recv> {
    target: Write<'a, 'b, B>,
    plan: plan::Plan<'c>,
    ranges: plan::Prepared<'body, B>,
    old: usize,
    peak: usize,
    end: u64,
    final_size: Option<u64>,
    readable: bool,
}

impl<'a, 'b, 'c, 'body, B: stream::Recv> Input<'a, 'b, 'c, 'body, B> {
    pub(in crate::conn) fn try_new(
        target: Write<'a, 'b, B>,
        segs: &'c mut Vec<ops::Range<u64>>,
        parts: &'c mut Vec<inserts::Part>,
    ) -> Result<Self, ranges::Error> {
        let old = target.entry.buffer.ranges;
        let plan = Read::new(&target.entry.buffer, target.arena)
            .try_plan(segs, parts)
            .map_err(stream::Capacity::from)
            .map_err(ranges::Error::from)?;
        Ok(Self {
            target,
            plan,
            ranges: plan::Prepared::Empty,
            old,
            peak: old,
            end: 0,
            final_size: None,
            readable: false,
        })
    }

    pub(in crate::conn) fn try_push(
        &mut self,
        offset: VarInt,
        record: plan::Record,
        data: stream::Payload<'body, B>,
        boundary: frame::Boundary,
    ) -> Result<(), ranges::Error> {
        let end = record.end(offset);
        self.readable |= record.len() != 0 || matches!(boundary, frame::Boundary::End);
        record.prepare(&mut self.plan, offset, data, &mut self.ranges)?;
        if !<B::Ready as map::raw::Queue<B>>::SEGMENTED {
            self.peak = self.peak.max(self.plan.len());
        }
        self.end = self.end.max(end);
        if matches!(boundary, frame::Boundary::End) {
            self.final_size = Some(end);
        }
        Ok(())
    }

    pub(in crate::conn) fn try_finish(self) -> Result<recv::Prepared<'body, B>, ranges::Error> {
        let slots = capacity::Count::try_from(if <B::Ready as map::raw::Queue<B>>::SEGMENTED {
            self.ranges.slots()
        } else {
            self.peak - self.old
        })
        .map_err(stream::Capacity::Count)?;
        let bytes = (self.plan.next() - self.target.entry.buffer.next) as usize;
        <B::Ready as map::raw::Queue<B>>::try_reserve(
            &mut self.target.entry.buffer.assembled,
            bytes,
        )?;
        Ok(recv::Prepared {
            ranges: self.ranges,
            end: self.end,
            final_size: self.final_size,
            slots,
            readable: self.readable,
        })
    }
}

pub(in crate::conn::stream::resident::slot::store::recv::map) struct Read<'a, B: stream::Recv> {
    buffer: &'a recv::Buffer<B>,
    arena: &'a depot::raw::Arena<map::Node<B>, map::Tag>,
}

impl<'a, B: stream::Recv> Read<'a, B> {
    pub(in crate::conn::stream::resident::slot::store::recv::map) fn new(
        buffer: &'a recv::Buffer<B>,
        arena: &'a depot::raw::Arena<map::Node<B>, map::Tag>,
    ) -> Self {
        Self { buffer, arena }
    }

    pub(in crate::conn::stream::resident::slot::store::recv::map) fn try_plan<'b>(
        &self,
        segs: &'b mut Vec<ops::Range<u64>>,
        parts: &'b mut Vec<inserts::Part>,
    ) -> Result<plan::Plan<'b>, detail::Ranges> {
        segs.clear();
        for node in unsafe { self.arena.iter(&self.buffer.head) } {
            if segs.len() == segs.capacity() {
                return Err(detail::Ranges::Ranges {
                    current: segs.len(),
                    additional: 1,
                    capacity: segs.capacity(),
                });
            }
            // SAFETY: the current exclusive owner admitted this exact next slot.
            unsafe { alloc::raw::Vacant::new(segs) }.insert(node.start..node.end());
        }
        parts.clear();
        Ok(plan::Plan::new(self.buffer.next, segs, parts))
    }
}

const _: () = assert!(mem::size_of::<Read<'static, Vec<u8>>>() == 2 * mem::size_of::<usize>());

const _: () =
    assert!(ranges::MAX + crate::conn::MAX_FRAMES_PER_PACKET <= usize::MAX / u16::MAX as usize);
