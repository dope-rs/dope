use crate::errors::detail;
use crate::{
    stream,
    wire::ranges::{
        self, MAX,
        inserts::Part,
        mask::Spans,
        plan::{Piece, Placement, Prepared, Segment},
    },
};
use o3::alloc;
use o3::buffer::bytes::Source;
use o3::depot::array::Staging;
use std::{iter, mem, ops::Range};

pub(super) fn append<'body, B: stream::Recv>(
    target: &mut Prepared<'body, B>,
    spans: Spans<'_>,
    offset: u64,
    place: Placement,
    data: Source<'body, B>,
    layout: stream::Layout,
) -> Result<(), ranges::Error> {
    let count = spans.pieces();
    let mut compact = 0;
    let mut parts = spans.map(|span| {
        let range = offset + span.start as u64..offset + span.end as u64;
        let part = Part::new(offset, range, compact);
        compact = part.compact_end();
        part
    });
    let Some(first) = parts.next() else {
        return Ok(());
    };
    let prefix = match target {
        Prepared::Empty if count == 1 => {
            let payload = first.extent(layout).try_project(data)?;
            *target = Prepared::One(Piece::try_new(first, place, payload)?);
            return Ok(());
        }
        Prepared::Empty => 0,
        Prepared::One(_) => 1,
        Prepared::Many(pieces) => {
            alloc::Global.try_grow(pieces, count).map_err(|error| {
                stream::Capacity::Allocation {
                    error,
                    requested: count,
                }
            })?;
            let start = pieces.len();
            let result = fill(pieces, first, parts, place, data, layout);
            if result.is_err() {
                pieces.truncate(start);
            }
            return result;
        }
    };
    let total = prefix + count;
    let mut pieces =
        alloc::Global
            .try_vec(total)
            .map_err(|error| stream::Capacity::Allocation {
                error,
                requested: total,
            })?;
    if let Prepared::One(piece) = mem::replace(target, Prepared::Empty) {
        // SAFETY: the reservation includes this existing piece.
        alloc::raw::Vacant::new(&mut pieces).insert(piece);
    }
    if let Err(error) = fill(&mut pieces, first, parts, place, data, layout) {
        pieces.truncate(prefix);
        if let Some(piece) = pieces.pop() {
            *target = Prepared::One(piece);
        }
        return Err(error);
    }
    *target = Prepared::Many(pieces);
    Ok(())
}

fn fill<'body, B: stream::Recv>(
    pieces: &mut Vec<Piece<'body, B>>,
    mut last: Part,
    parts: impl Iterator<Item = Part>,
    place: Placement,
    data: Source<'body, B>,
    layout: stream::Layout,
) -> Result<(), ranges::Error> {
    for next in parts {
        let part = mem::replace(&mut last, next);
        let payload = part.extent(layout).try_slice(&data)?;
        let piece = Piece::try_new(part, place, payload)?;
        // SAFETY: the original reservation covers this exact admitted frame.
        alloc::raw::Vacant::new(pieces).insert(piece);
    }
    let payload = last.extent(layout).try_project(data)?;
    let piece = Piece::try_new(last, place, payload)?;
    // SAFETY: the last reserved slot consumes the original owner.
    alloc::raw::Vacant::new(pieces).insert(piece);
    Ok(())
}

pub(super) fn advance(rows: &mut Staging<'_, Segment, MAX>, next: &mut u64) {
    let mut count = 0;
    for span in rows.iter() {
        if span.start > *next {
            break;
        }
        *next = (*next).max(span.end);
        count += 1;
    }
    rows.advance(count);
}

pub(super) fn try_merge(
    rows: &mut Staging<'_, Segment, MAX>,
    parts: &[Part],
) -> Result<(), detail::Ranges> {
    let count = parts.len();
    let Some(mut merge) = rows.try_merge(count) else {
        return Err(super::full(MAX - rows.len()));
    };
    for (index, part) in parts.iter().enumerate().rev() {
        let before = merge.before();
        let start = if before.last().is_none_or(|row| row.start < part.start()) {
            before.len()
        } else if index + 1 == count {
            before.partition_point(|row| row.start < part.start())
        } else {
            before
                .iter()
                .rposition(|row| row.start < part.start())
                .map_or(0, |at| at + 1)
        };
        let segment = Segment {
            start: part.start(),
            end: part.end(),
        };
        if merge.insert(start, segment).is_err() {
            unreachable!("merge")
        }
    }
    Ok(())
}

pub(super) fn collect<'a>(
    parts: &'a mut Staging<'_, Part, MAX>,
    segments: &[Segment],
    extent: Range<u64>,
    next: u64,
    limit: usize,
) -> Result<&'a [Part], detail::Ranges> {
    parts.clear();
    let mut cursor = extent.start.max(next);
    let segments = if segments.last().is_none_or(|row| row.end <= cursor) {
        &[]
    } else if segments.first().is_some_and(|row| row.end <= cursor) {
        &segments[segments.partition_point(|row| row.end <= cursor)..]
    } else {
        segments
    };
    let mut compact = 0;
    let tail = Segment {
        start: extent.end,
        end: extent.end,
    };
    for segment in segments.iter().chain(iter::once(&tail)) {
        if cursor >= extent.end {
            break;
        }
        if cursor < segment.start {
            let part = Part::new(extent.start, cursor..segment.start.min(extent.end), compact);
            compact = part.compact_end();
            if parts.try_push(part, limit).is_err() {
                return Err(super::full(limit));
            }
        }
        cursor = cursor.max(segment.end);
    }
    Ok(parts)
}
