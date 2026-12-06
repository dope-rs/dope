use crate::errors::detail;
use std::{ops, slice};

use o3::buffer::write::{self, Sink as _};

use crate::conn::stream::resident::slot::store::recv::map;
use crate::stream;
use crate::wire::{
    frame,
    ranges::{self, inserts, sealed},
    varint,
};
use frame::body;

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
        payload: stream::Payload<'body, stream::Projection<B>>,
    ) -> Result<Self, stream::Capacity> {
        Ok(match place {
            Placement::Ready => Self::Ready {
                part,
                bytes: <B::Ready as map::raw::Queue<B>>::try_prepare(payload)?,
            },
            Placement::Gap => Self::Gap {
                part,
                bytes: payload.try_owned()?,
            },
        })
    }
}

#[derive(Clone, Copy)]
pub(super) enum Placement {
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
        let extent = offset.get()..self.end(offset);
        let Plan {
            next,
            segments,
            parts,
        } = plan;
        let Some(source) = Plan::try_parts::<false>(*next, segments, parts, &extent)
            .map_err(|error| detail::Copying::Range(limit(error)))?
        else {
            return Ok(());
        };
        let (parts, place) = source.parts();
        let through = match place {
            Placement::Ready => parts.len(),
            Placement::Gap => parts.len().min(segments.capacity() - segments.len() + 1),
        };
        for (index, part) in parts[..through].iter().enumerate() {
            let copy = match body::part(body, data, part.range()) {
                Ok(bytes) => out.write_slice(bytes).map_err(detail::Copying::Capacity),
                Err(error) => Err(detail::Copying::Projection(error)),
            };
            if let Err(error) = copy {
                if matches!(place, Placement::Gap) {
                    sealed::merge(segments, &parts[..index])
                        .map_err(|error| detail::Copying::Range(limit(error)))?;
                }
                return Err(error);
            }
        }
        Plan::try_apply(next, segments, extent.end, parts, place)
            .map_err(|error| detail::Copying::Range(limit(error)))
    }

    pub(crate) fn prepare<'body, B: stream::Recv>(
        self,
        plan: &mut Plan<'_>,
        offset: varint::VarInt,
        data: stream::Payload<'body, B>,
        prepared: &mut Prepared<'body, B>,
    ) -> Result<(), ranges::Error> {
        let layout = data.layout();
        let extent = offset.get()..self.end(offset);
        let Some(source) = plan.try_select::<false>(&extent).map_err(limit)? else {
            return Ok(());
        };
        let (parts, place) = source.parts();
        sealed::append(prepared, parts, place, data, layout)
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
        let extent = offset.get()..record.end(offset);
        let bytes = match self.try_select::<true>(&extent)? {
            Some(source) => source
                .parts()
                .0
                .last()
                .map_or(0, |part| part.compact_end() as usize),
            None => 0,
        };
        Ok(Added {
            record: record.with_bytes(bytes),
        })
    }

    fn try_select<const ADMIT: bool>(
        &mut self,
        extent: &ops::Range<u64>,
    ) -> Result<Option<Parts<'_>>, detail::Ranges> {
        let Some(source) = Self::try_parts::<ADMIT>(self.next, self.segments, self.parts, extent)?
        else {
            return Ok(None);
        };
        let (parts, place) = source.parts();
        Self::try_apply(&mut self.next, self.segments, extent.end, parts, place)?;
        Ok(Some(source))
    }

    fn try_parts<'a, const ADMIT: bool>(
        next: u64,
        segments: &[ops::Range<u64>],
        parts: &'a mut Vec<inserts::Part>,
        extent: &ops::Range<u64>,
    ) -> Result<Option<Parts<'a>>, detail::Ranges> {
        if extent.is_empty() || extent.end <= next {
            return Ok(None);
        }
        let prefix = extent.start <= next;
        if prefix && segments.first().is_none_or(|seg| seg.start >= extent.end) {
            return Ok(Some(Parts::Prefix(inserts::Part::new(
                extent.start,
                next..extent.end,
                0,
            ))));
        }
        let cap = if ADMIT && !prefix {
            ranges::MAX - segments.len()
        } else {
            ranges::MAX
        };
        sealed::collect(parts, segments, extent, next, cap)?;
        Ok(Some(if prefix {
            Parts::Ready(parts)
        } else {
            Parts::Gap(parts)
        }))
    }

    fn try_apply(
        next: &mut u64,
        segments: &mut Vec<ops::Range<u64>>,
        end: u64,
        parts: &[inserts::Part],
        place: Placement,
    ) -> Result<(), detail::Ranges> {
        match place {
            Placement::Ready => {
                *next = end;
                Self::drain(next, segments);
                Ok(())
            }
            Placement::Gap => sealed::merge(segments, parts),
        }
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
            segments.drain(..count);
        }
    }
}

const _: () = assert!(usize::BITS <= u64::BITS);
const _: () = assert!(std::mem::size_of::<Record>() == 2 * std::mem::size_of::<u16>());
