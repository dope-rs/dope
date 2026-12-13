use crate::conn::{stream::resident, wire::ingress::frames::record};
use crate::{
    conn::stream::resident::slot::store::recv::{self, map, state},
    stream,
    wire::{
        ranges::{self, Mask, plan},
        stream::Id,
    },
};
use o3::buffer::bytes::Source;
use o3::depot::queue::indexed::keyed;
use std::mem;

pub trait Destination<B: stream::Recv> {
    type Output;
    const EMPTY: Self::Output;
    fn transfer(self, buffer: Write<'_, B>) -> (Self::Output, u64);
}

impl<B: stream::Recv> Destination<B> for &mut Vec<u8> {
    type Output = Result<usize, stream::Capacity>;
    const EMPTY: Self::Output = Ok(0);

    fn transfer(self, buffer: Write<'_, B>) -> (Self::Output, u64) {
        let value = state::read(buffer, self);
        let free = value.as_ref().copied().unwrap_or(0) as u64;
        (value, free)
    }
}

impl<B: stream::Recv> Destination<B> for () {
    type Output = Option<B>;
    const EMPTY: Self::Output = None;

    fn transfer(self, buffer: Write<'_, B>) -> (Self::Output, u64) {
        match state::read_buffer(buffer) {
            Some((buffer, count)) => (Some(buffer), count as u64),
            None => (None, 0),
        }
    }
}

pub struct Write<'a, B: stream::Recv> {
    pub(super) row: keyed::Write<'a, map::Row<B>, map::Node<B>, map::Lane<B>>,
}

impl<B: stream::Recv> Write<'_, B> {
    pub(in crate::conn::stream::resident::slot::store::recv) fn entry(
        &mut self,
    ) -> &mut recv::Entry<B> {
        &mut self.row.get_mut().value
    }

    pub(super) fn clear(&mut self) {
        self.row.clear();
        if let Some(ready) =
            <B::Ready as map::Queue<B>>::contiguous(&mut self.entry().buffer.assembled)
        {
            ready.clear();
        }
    }
}

const _: () = assert!(mem::size_of::<Write<'static, Vec<u8>>>() == 2 * mem::size_of::<usize>());

pub(in crate::conn) struct Claim(pub(super) Option<resident::Key>, pub(super) Id);

impl Claim {
    pub(in crate::conn) fn into_parts(self) -> (Option<resident::Key>, Id) {
        (self.0, self.1)
    }
}

pub(in crate::conn) struct Input<'body, B: stream::Recv> {
    ranges: plan::Prepared<'body, B>,
    end: u64,
}

impl<'body, B: stream::Recv> Input<'body, B> {
    pub(in crate::conn) fn new() -> Self {
        Self {
            ranges: plan::Prepared::Empty,
            end: 0,
        }
    }

    pub(in crate::conn) fn try_push(
        &mut self,
        mask: &Mask,
        row: &record::StreamRecord,
        data: Source<'body, stream::Projection<B>>,
    ) -> Result<(), ranges::Error> {
        let record = row.payload.record;
        let end = record.prepare(mask, row.offset, row.data().start, data, &mut self.ranges)?;
        self.end = self.end.max(end);
        Ok(())
    }

    pub(in crate::conn) fn try_finish(
        self,
        target: &mut recv::Entry<B>,
        reserve: record::Reserve,
        slots: &mut usize,
    ) -> Result<recv::Prepared<'body, B>, ranges::Error> {
        <B::Ready as map::Queue<B>>::try_reserve(
            &mut target.buffer.assembled,
            reserve.bytes as usize,
        )?;
        *slots += if <B::Ready as map::Queue<B>>::SEGMENTED {
            self.ranges.slots()
        } else {
            usize::from(reserve.gaps)
        };
        Ok(recv::Prepared {
            ranges: self.ranges,
            end: self.end,
            notice: reserve.notice,
        })
    }
}

const _: () =
    assert!(ranges::MAX + crate::conn::MAX_FRAMES_PER_PACKET <= usize::MAX / u16::MAX as usize);
