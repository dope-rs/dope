use crate::errors::detail;
use std::{mem, ops, ptr, slice};

use o3::alloc::{self, VecExt as _};
use o3::buffer::write::{self, Sink as _};

use crate::conn::stream::resident::slot::store::recv::map;
use crate::stream;
use crate::wire::{
    frame,
    ranges::{self, inserts},
    varint,
};
use map::ready;

/// Metadata commit proof keeping driver-owned ranges within their dispatch turn.
/// Segments remain sorted gaps strictly beyond `next` between operations.
/// Prefix pieces use no gap slots; their independent `MAX` bound fits replay scratch.
pub(crate) struct Plan<'a> {
    next: u64,
    segments: &'a mut Vec<ops::Range<u64>>,
    parts: &'a mut Vec<inserts::Part>,
}

pub(crate) struct Added {
    record: Record,
}

pub(crate) enum Piece<'body, B: stream::Recv> {
    Ready {
        part: inserts::Part,
        bytes: <B::Ready as ready::raw::Queue<B>>::Input<'body>,
    },
    Gap {
        part: inserts::Part,
        bytes: stream::Projection<B>,
    },
}

impl<'body, B: stream::Recv> Piece<'body, B> {
    fn try_new(
        part: inserts::Part,
        place: Placement,
        payload: stream::Payload<'body, stream::Projection<B>>,
    ) -> Result<Self, stream::Capacity> {
        Ok(match place {
            Placement::Ready => Self::Ready {
                part,
                bytes: <B::Ready as ready::raw::Queue<B>>::try_prepare(payload)?,
            },
            Placement::Gap => Self::Gap {
                part,
                bytes: payload.try_owned()?,
            },
        })
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Placement {
    Ready,
    Gap,
}

pub(crate) enum Prepared<'body, B: stream::Recv> {
    Empty,
    One(Piece<'body, B>),
    Many(Vec<Piece<'body, B>>),
}

enum Parts<'a> {
    Prefix(inserts::Part),
    Ready(&'a [inserts::Part]),
    Gap(&'a [inserts::Part]),
}

impl Parts<'_> {
    fn parts(&self) -> (&[inserts::Part], Placement) {
        match self {
            Self::Prefix(part) => (slice::from_ref(part), Placement::Ready),
            Self::Ready(parts) => (parts, Placement::Ready),
            Self::Gap(parts) => (parts, Placement::Gap),
        }
    }
}

fn limit(error: detail::Ranges) -> stream::Capacity {
    let detail::Ranges::Ranges {
        current, capacity, ..
    } = error;
    stream::Capacity::Limit {
        required: current + 1,
        available: capacity,
    }
}

impl<'body, B: stream::Recv> Prepared<'body, B> {
    fn pieces(&self) -> &[Piece<'body, B>] {
        match self {
            Self::Empty => &[],
            Self::One(piece) => slice::from_ref(piece),
            Self::Many(pieces) => pieces,
        }
    }

    fn try_append(
        &mut self,
        parts: &[inserts::Part],
        place: Placement,
        data: stream::Payload<'body, B>,
        layout: stream::Layout,
    ) -> Result<(), ranges::Error> {
        let Some((last, prefix)) = parts.split_last() else {
            return Ok(());
        };
        if matches!(self, Self::Empty) && prefix.is_empty() {
            *self = Self::One(Piece::try_new(
                *last,
                place,
                data.try_project(last.extent(layout))?,
            )?);
            return Ok(());
        }
        let count = parts.len();
        let append = |pieces: &mut Vec<Piece<'body, B>>| -> Result<(), ranges::Error> {
            for part in prefix {
                let piece = Piece::try_new(*part, place, data.try_slice(part.extent(layout))?)?;
                // SAFETY: both callers reserve count = prefix.len() + 1 slots
                // in this exact vector. Each source inserts once; construction
                // cannot access the retained vector or change its capacity.
                unsafe { alloc::raw::Vacant::new(pieces) }.insert(piece);
            }
            let piece = Piece::try_new(*last, place, data.try_project(last.extent(layout))?)?;
            // SAFETY: the same reservation retains the final source's slot.
            unsafe { alloc::raw::Vacant::new(pieces) }.insert(piece);
            Ok(())
        };
        match self {
            Self::Many(pieces) => {
                pieces
                    .try_grow(count)
                    .map_err(|error| stream::Capacity::Allocation {
                        error,
                        requested: count,
                    })?;
                append(pieces)
            }
            Self::Empty | Self::One(_) => {
                let required = self.pieces().len() + count;
                let mut pieces =
                    Vec::try_new(required).map_err(|error| stream::Capacity::Allocation {
                        error,
                        requested: required,
                    })?;
                if let Self::One(piece) = mem::replace(self, Self::Empty) {
                    // SAFETY: required includes this old owner and all new spans.
                    unsafe { alloc::raw::Vacant::new(&mut pieces) }.insert(piece);
                }
                let result = append(&mut pieces);
                *self = Self::Many(pieces);
                result
            }
        }
    }

    pub(crate) fn slots(&self) -> usize {
        self.pieces()
            .iter()
            .filter(|piece| {
                <B::Ready as ready::raw::Queue<B>>::SEGMENTED || matches!(piece, Piece::Gap { .. })
            })
            .count()
    }
}

#[derive(Clone, Copy, Default)]
#[repr(C)]
pub(crate) struct Record {
    len: u16,
    bytes: u16,
}

impl Added {
    pub(crate) const fn bytes(&self) -> usize {
        self.record.bytes()
    }

    pub(crate) const fn record(&self) -> Record {
        self.record
    }
}

impl Record {
    pub(crate) const fn from_bits(bits: u32) -> Self {
        Self {
            len: bits as u16,
            bytes: (bits >> u16::BITS) as u16,
        }
    }

    pub(crate) fn full(len: usize) -> Option<Self> {
        let len = u16::try_from(len).ok()?;
        Some(Self { len, bytes: len })
    }

    pub(crate) const fn len(self) -> usize {
        self.len as usize
    }

    pub(super) const fn bounded_len(self) -> u16 {
        self.len
    }

    pub(crate) const fn bytes(self) -> usize {
        self.bytes as usize
    }

    pub(crate) fn end(self, offset: varint::VarInt) -> u64 {
        offset.get() + u64::from(self.len)
    }

    pub(crate) const fn bits(self) -> u32 {
        self.len as u32 | (self.bytes as u32) << u16::BITS
    }

    fn with_bytes(self, bytes: usize) -> Self {
        Self {
            len: self.len,
            bytes: bytes as u16,
        }
    }

    pub(crate) fn try_copy(
        self,
        plan: &mut Plan<'_>,
        offset: varint::VarInt,
        body: &[u8],
        data: &ops::Range<usize>,
        out: &mut write::raw::Spare<'_>,
    ) -> Result<(), detail::Copying> {
        let extent = inserts::Input::new(offset, self);
        let Plan {
            next,
            segments,
            parts,
        } = plan;
        let Some(source) = Plan::try_parts::<false>(*next, segments, parts, extent)
            .map_err(|error| detail::Copying::Range(limit(error)))?
        else {
            return Ok(());
        };
        let (parts, place) = source.parts();
        match place {
            Placement::Ready => {
                for part in parts {
                    out.write_slice(frame::body::part(body, data, part.range())?)?;
                }
                *next = extent.end();
                Plan::drain(next, segments);
            }
            Placement::Gap => {
                for part in parts {
                    out.write_slice(frame::body::part(body, data, part.range())?)?;
                    Plan::try_gap(segments, *part)
                        .map_err(|error| detail::Copying::Range(limit(error)))?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn prepare<'body, B: stream::Recv>(
        self,
        plan: &mut Plan<'_>,
        offset: varint::VarInt,
        data: stream::Payload<'body, B>,
        prepared: &mut Prepared<'body, B>,
    ) -> Result<(), ranges::Error> {
        let layout = data.layout();
        let extent = inserts::Input::new(offset, self);
        let Plan {
            next,
            segments,
            parts,
        } = plan;
        let Some(source) =
            Plan::try_parts::<false>(*next, segments, parts, extent).map_err(limit)?
        else {
            return Ok(());
        };
        let (parts, place) = source.parts();
        Plan::try_apply(next, segments, extent, parts, place).map_err(limit)?;
        prepared.try_append(parts, place, data, layout)
    }
}

impl Plan<'_> {
    pub(crate) fn empty<'a>(
        segs: &'a mut Vec<ops::Range<u64>>,
        parts: &'a mut Vec<inserts::Part>,
    ) -> Plan<'a> {
        segs.clear();
        parts.clear();
        Plan {
            next: 0,
            segments: segs,
            parts,
        }
    }

    pub(crate) fn new<'a>(
        next: u64,
        segs: &'a mut Vec<ops::Range<u64>>,
        parts: &'a mut Vec<inserts::Part>,
    ) -> Plan<'a> {
        Plan {
            next,
            segments: segs,
            parts,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.segments.len()
    }

    pub(crate) fn next(&self) -> u64 {
        self.next
    }

    pub(crate) fn try_insert(
        &mut self,
        offset: varint::VarInt,
        record: Record,
    ) -> Result<Added, detail::Ranges> {
        let extent = inserts::Input::new(offset, record);
        let Self {
            next,
            segments,
            parts,
        } = self;
        let Some(source) = Self::try_parts::<true>(*next, segments, parts, extent)? else {
            return Ok(Added {
                record: record.with_bytes(0),
            });
        };
        let (parts, place) = source.parts();
        Self::try_apply(next, segments, extent, parts, place)?;
        let bytes = parts.last().map_or(0, |part| part.compact_end() as usize);
        Ok(Added {
            record: record.with_bytes(bytes),
        })
    }

    fn try_parts<'a, const ADMIT: bool>(
        next: u64,
        segments: &[ops::Range<u64>],
        parts: &'a mut Vec<inserts::Part>,
        extent: inserts::Input,
    ) -> Result<Option<Parts<'a>>, detail::Ranges> {
        if extent.len() == 0 || extent.end() <= next {
            return Ok(None);
        }
        let prefix = extent.start() <= next;
        if prefix && !segments.first().is_some_and(|seg| seg.start < extent.end()) {
            return Ok(Some(Parts::Prefix(extent.part(next..extent.end(), 0))));
        }
        let cap = if ADMIT && !prefix {
            ranges::MAX - segments.len()
        } else {
            ranges::MAX
        };
        inserts::try_collect(parts, segments.iter().cloned(), extent, next, cap)?;
        Ok(Some(if prefix {
            Parts::Ready(parts)
        } else {
            Parts::Gap(parts)
        }))
    }

    fn try_apply(
        next: &mut u64,
        segments: &mut Vec<ops::Range<u64>>,
        extent: inserts::Input,
        parts: &[inserts::Part],
        place: Placement,
    ) -> Result<(), detail::Ranges> {
        match place {
            Placement::Ready => {
                *next = extent.end();
                Self::drain(next, segments);
            }
            Placement::Gap => {
                for &part in parts {
                    Self::try_gap(segments, part)?;
                }
            }
        }
        Ok(())
    }

    fn try_gap(
        segments: &mut Vec<ops::Range<u64>>,
        part: inserts::Part,
    ) -> Result<(), detail::Ranges> {
        let part = part.start()..part.end();
        alloc::Gap::partition(segments, |seg| seg.start < part.start)
            .try_insert(part)
            .map_err(|_| detail::Ranges::Ranges {
                current: segments.len(),
                additional: 1,
                capacity: segments.capacity(),
            })
    }

    fn drain(next: &mut u64, segments: &mut Vec<ops::Range<u64>>) {
        let mut count = 0;
        for seg in segments.iter() {
            if seg.start > *next {
                break;
            }
            *next = (*next).max(seg.end);
            count += 1;
        }
        if count != 0 {
            let keep = segments.len() - count;
            // SAFETY: traversal counted a prefix of this unchanged exclusive
            // vector. Range<u64> owns no drop state. Moving the retained suffix
            // and shortening the initialized length removes exactly that prefix.
            unsafe {
                let base = segments.as_mut_ptr();
                ptr::copy(base.add(count), base, keep);
                segments.set_len(keep);
            }
        }
    }
}

const _: () = assert!(usize::BITS <= u64::BITS);
const _: () = assert!(std::mem::size_of::<Record>() == 2 * std::mem::size_of::<u16>());
