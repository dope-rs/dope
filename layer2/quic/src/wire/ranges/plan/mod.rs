use crate::errors::detail;
use std::{mem::MaybeUninit, ops};

use o3::buffer::{
    bytes::Source,
    write::{self, Sink as _},
};
use o3::depot::array::Staging;

use crate::conn::stream::resident::slot::store::recv::map;
use crate::stream;
use crate::wire::{
    frame,
    ranges::{self, MAX, Mask, inserts, mask::Cuts},
    varint,
};
use frame::body;

mod sealed;

#[derive(Clone, Copy)]
struct Segment {
    start: u64,
    end: u64,
}

pub(crate) struct Plan<'a> {
    next: u64,
    segments: Staging<'a, Segment, MAX>,
    parts: Staging<'a, inserts::Part, MAX>,
}

fn full(capacity: usize) -> detail::Ranges {
    detail::Ranges::Ranges {
        current: capacity,
        additional: 1,
        capacity,
    }
}

impl<'a, const N: usize, const W: usize> From<&'a mut [MaybeUninit<[usize; W]>; N]> for Plan<'a> {
    fn from(rows: &'a mut [MaybeUninit<[usize; W]>; N]) -> Self {
        let (segments, parts) = Staging::pair(rows);
        Self {
            next: 0,
            segments,
            parts,
        }
    }
}

impl Plan<'_> {
    pub(crate) fn try_seed(
        mut self,
        next: u64,
        ranges: impl Iterator<Item = ops::Range<u64>>,
    ) -> Result<Self, detail::Ranges> {
        self.next = next;
        for range in ranges {
            let segment = Segment {
                start: range.start,
                end: range.end,
            };
            if self.segments.try_push(segment, MAX).is_err() {
                return Err(full(MAX));
            }
        }
        Ok(self)
    }

    pub(crate) fn try_insert(
        &mut self,
        offset: varint::VarInt,
        wire: usize,
        record: Record,
        mask: &mut Mask,
    ) -> Result<Record, detail::Ranges> {
        let start = offset.get();
        let end = record.end(offset);
        if start == end || end <= self.next {
            return Ok(Record { bytes: 0, ..record });
        }
        let segments = &self.segments;
        let prefix = start <= self.next;
        let admitted = if prefix && segments.first().is_none_or(|seg| seg.start >= end) {
            if start == self.next {
                Record {
                    place: Placement::Whole,
                    ..record
                }
            } else {
                Record {
                    cuts: Cuts::one((self.next - start) as usize),
                    bytes: (end - self.next) as u16,
                    ..record
                }
            }
        } else {
            let limit = if prefix { MAX } else { MAX - segments.len() };
            let parts = sealed::collect(&mut self.parts, segments, start..end, self.next, limit)?;
            let place = if prefix {
                Placement::Ready
            } else {
                sealed::try_merge(&mut self.segments, parts)?;
                Placement::Gap
            };
            Record {
                len: record.len,
                bytes: parts.last().map_or(0, |part| part.compact_end() as u16),
                cuts: mask.record(wire..wire + record.len(), parts),
                place,
            }
        };
        if prefix {
            self.next = end;
            sealed::advance(&mut self.segments, &mut self.next);
        }
        Ok(admitted)
    }

    pub(crate) fn next(&self) -> u64 {
        self.next
    }

    pub(crate) fn len(&self) -> usize {
        self.segments.len()
    }
}

pub(crate) enum Piece<'body, B: stream::Recv> {
    Ready {
        end: u64,
        bytes: <B::Ready as map::Queue<B>>::Input<'body>,
    },
    Gap {
        part: inserts::Part,
        bytes: stream::Projection<B>,
    },
}

impl<'body, B: stream::Recv> Piece<'body, B> {
    fn try_ready(
        end: u64,
        payload: Source<'body, stream::Projection<B>>,
    ) -> Result<Self, stream::Capacity> {
        Ok(Self::Ready {
            end,
            bytes: <B::Ready as map::Queue<B>>::try_prepare(payload)?,
        })
    }

    pub(super) fn try_new(
        part: inserts::Part,
        place: Placement,
        payload: Source<'body, stream::Projection<B>>,
    ) -> Result<Self, stream::Capacity> {
        match place {
            Placement::Ready | Placement::Whole => Self::try_ready(part.end(), payload),
            Placement::Gap => Ok(Self::Gap {
                part,
                bytes: stream::Projection::try_owned(payload)?,
            }),
        }
    }
}

#[derive(Clone, Copy, Default)]
pub(super) enum Placement {
    Whole,
    #[default]
    Ready,
    Gap,
}

pub(crate) enum Prepared<'body, B: stream::Recv> {
    Empty,
    One(Piece<'body, B>),
    Many(Vec<Piece<'body, B>>),
}

impl<B: stream::Recv> Prepared<'_, B> {
    /// The segmented consumer reserves one node for each prepared piece.
    pub(crate) fn slots(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One(_) => 1,
            Self::Many(pieces) => pieces.len(),
        }
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) struct Record {
    len: u16,
    bytes: u16,
    cuts: Cuts,
    place: Placement,
}

impl Record {
    pub(crate) fn full(len: usize) -> Option<Self> {
        let len = u16::try_from(len).ok()?;
        Some(Self {
            len,
            bytes: len,
            ..Self::default()
        })
    }

    pub(crate) const fn len(self) -> usize {
        self.len as usize
    }
    pub(crate) const fn bytes(self) -> usize {
        self.bytes as usize
    }

    pub(crate) fn end(self, offset: varint::VarInt) -> u64 {
        offset.get() + u64::from(self.len)
    }

    pub(crate) fn try_copy(
        self,
        mask: &Mask,
        body: &[u8],
        wire: ops::Range<usize>,
        out: &mut write::raw::Spare<'_>,
    ) -> Result<(), detail::Copying> {
        if self.bytes == 0 {
            return Ok(());
        }
        let bytes = body::resolve(body, wire.clone())?;
        if matches!(self.place, Placement::Whole) {
            out.write_slice(bytes)?;
        } else {
            for span in self.cuts.spans(mask, wire, self.bytes) {
                out.write_slice(bytes.get(span).ok_or(frame::Projection)?)?;
            }
        }
        Ok(())
    }

    pub(crate) fn prepare<'body, B: stream::Recv>(
        self,
        mask: &Mask,
        offset: varint::VarInt,
        wire: usize,
        data: Source<'body, stream::Projection<B>>,
        prepared: &mut Prepared<'body, B>,
    ) -> Result<u64, ranges::Error> {
        let end = self.end(offset);
        if self.bytes == 0 {
            return Ok(end);
        }
        if matches!(self.place, Placement::Whole) && matches!(prepared, Prepared::Empty) {
            *prepared = Prepared::One(Piece::try_ready(end, data)?);
            return Ok(end);
        }
        let (data, layout) = match data {
            Source::Borrowed(bytes) => (Source::Borrowed(bytes), stream::Layout::Full),
            Source::Owned(bytes) => {
                let bytes = bytes.into_inner();
                let layout = bytes.layout();
                (Source::Owned(bytes), layout)
            }
        };
        let spans = self.cuts.spans(mask, wire..wire + self.len(), self.bytes);
        sealed::append(prepared, spans, offset.get(), self.place, data, layout)?;
        Ok(end)
    }
}
