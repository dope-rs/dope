use crate::errors::detail;
use std::{mem::MaybeUninit, ops};

use o3::buffer::{
    bytes::Source,
    write::{self, Sink as _},
};

use crate::conn::stream::resident::slot::store::recv::map;
use crate::stream;
use crate::wire::{
    frame,
    ranges::{self, MAX, Mask, inserts},
    varint,
};
use frame::body;

pub(crate) mod sealed;

/// Range admission finishes before the same workspace stages resident leases.
pub(crate) struct Shadow {
    segments: [MaybeUninit<ops::Range<u64>>; MAX],
    parts: [MaybeUninit<inserts::Part>; MAX],
}

pub(crate) struct Plan<'a> {
    next: u64,
    len: usize,
    shadow: &'a mut Shadow,
}

impl<'a> Plan<'a> {
    pub(crate) fn empty(shadow: &'a mut Shadow) -> Self {
        Self {
            next: 0,
            len: 0,
            shadow,
        }
    }

    pub(crate) fn try_new(
        shadow: &'a mut Shadow,
        next: u64,
        count: usize,
        ranges: impl Iterator<Item = ops::Range<u64>>,
    ) -> Result<Self, detail::Ranges> {
        if count > MAX {
            return Err(detail::Ranges::Ranges {
                current: MAX,
                additional: 1,
                capacity: MAX,
            });
        }
        let len = sealed::seed(shadow, ranges);
        Ok(Self { next, len, shadow })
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
            return Ok(record.admit(Placement::Ready, &[], wire, mask));
        }
        let (segments, slots) = sealed::split(self.shadow, self.len);
        let prefix = start <= self.next;
        let admitted = if prefix && segments.first().is_none_or(|seg| seg.start >= end) {
            record.admit(
                Placement::Ready,
                &[inserts::Part::new(start, self.next..end, 0)],
                wire,
                mask,
            )
        } else {
            let (limit, place) = if prefix {
                (MAX, Placement::Ready)
            } else {
                (MAX - self.len, Placement::Gap)
            };
            let parts = sealed::collect(slots, segments, start..end, self.next, limit)?;
            let admitted = record.admit(place, parts, wire, mask);
            if !prefix {
                let count = parts.len();
                sealed::merge(self.shadow, self.len, count);
                self.len += count;
                return Ok(admitted);
            }
            admitted
        };
        self.next = end;
        sealed::advance(self.shadow, &mut self.len, &mut self.next);
        Ok(admitted)
    }

    pub(crate) fn next(&self) -> u64 {
        self.next
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }
}

pub(crate) enum Piece<'body, B: stream::Recv> {
    Ready {
        part: inserts::Part,
        bytes: <B::Ready as map::raw::Queue<B>>::Input<'body>,
    },
    Gap {
        part: inserts::Part,
        bytes: stream::Projection<B>,
    },
}

impl<'body, B: stream::Recv> Piece<'body, B> {
    pub(super) fn try_new(
        part: inserts::Part,
        place: Placement,
        payload: Source<'body, stream::Projection<B>>,
    ) -> Result<Self, stream::Capacity> {
        Ok(match place {
            Placement::Ready => Self::Ready {
                part,
                bytes: <B::Ready as map::raw::Queue<B>>::try_prepare(payload)?,
            },
            Placement::Gap => Self::Gap {
                part,
                bytes: stream::Projection::try_owned(payload)?,
            },
        })
    }
}

#[derive(Clone, Copy, Default)]
pub(super) enum Placement {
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
    first: u16,
    pieces: u16,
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

    pub(super) fn admit(
        self,
        place: Placement,
        parts: &[inserts::Part],
        wire: usize,
        mask: &mut Mask,
    ) -> Self {
        if let [first, .., last] = parts {
            mask.record(
                wire..wire + self.len(),
                first.range().start..last.range().start,
                parts.array_windows(),
            );
        }
        Self {
            len: self.len,
            bytes: parts.last().map_or(0, |part| part.compact_end() as u16),
            first: parts.first().map_or(0, |part| part.range().start as u16),
            pieces: parts.len() as u16,
            place,
        }
    }

    pub(crate) fn try_copy(
        self,
        mask: &Mask,
        offset: varint::VarInt,
        body: &[u8],
        wire: ops::Range<usize>,
        out: &mut write::raw::Spare<'_>,
    ) -> Result<(), detail::Copying> {
        if self.pieces != 0 {
            let bytes = body::resolve(body, wire.clone())?;
            for part in mask.parts(offset, wire, self.first, self.bytes, self.pieces) {
                out.write_slice(bytes.get(part.range()).ok_or(frame::Projection)?)?;
            }
        }
        Ok(())
    }

    pub(crate) fn prepare<'body, B: stream::Recv>(
        self,
        mask: &Mask,
        offset: varint::VarInt,
        wire: usize,
        data: Source<'body, B>,
        prepared: &mut Prepared<'body, B>,
    ) -> Result<(), ranges::Error> {
        let layout = match &data {
            Source::Borrowed(_) => stream::Layout::Full,
            Source::Owned(bytes) => bytes.layout(),
        };
        let parts = mask.parts(
            offset,
            wire..wire + self.len(),
            self.first,
            self.bytes,
            self.pieces,
        );
        sealed::append(prepared, parts, self.place, data, layout)
    }
}
