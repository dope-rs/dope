use crate::{
    errors::detail,
    stream,
    wire::ranges::{
        self,
        inserts::Part,
        plan::{Piece, Placement, Prepared},
    },
};
use o3::alloc::{self, VecExt as _};
use std::{iter, mem, ops, ptr};

pub(super) fn collect(
    parts: &mut Vec<Part>,
    segments: &[ops::Range<u64>],
    extent: &ops::Range<u64>,
    next: u64,
    limit: usize,
) -> Result<(), detail::Ranges> {
    parts.clear();
    let limit = limit.min(parts.capacity());
    let mut slots = parts.spare_capacity_mut()[..limit].iter_mut();
    let mut cursor = extent.start.max(next);
    let segments = if segments.last().is_none_or(|row| row.end <= cursor) {
        &[]
    } else if segments.first().is_some_and(|row| row.end <= cursor) {
        &segments[segments.partition_point(|row| row.end <= cursor)..]
    } else {
        segments
    };
    let mut compact = 0;
    let result = 'scan: {
        let tail = extent.end..extent.end;
        for segment in segments.iter().chain(iter::once(&tail)) {
            if cursor >= extent.end {
                break;
            }
            if cursor < segment.start {
                let Some(slot) = slots.next() else {
                    break 'scan Err(detail::Ranges::Ranges {
                        current: limit,
                        additional: 1,
                        capacity: limit,
                    });
                };
                let part = Part::new(extent.start, cursor..segment.start.min(extent.end), compact);
                compact = part.compact_end();
                slot.write(part);
            }
            cursor = cursor.max(segment.end);
        }
        Ok(())
    };
    let count = limit - slots.len();
    // SAFETY: each consumed spare slot was initialized, including on rejection.
    unsafe { parts.set_len(count) };
    result
}

pub(super) fn merge(
    segments: &mut Vec<ops::Range<u64>>,
    parts: &[Part],
) -> Result<(), detail::Ranges> {
    let old = segments.len();
    let count = parts.len().min(segments.capacity() - old);
    let mut end = old;
    for (index, part) in parts[..count].iter().enumerate().rev() {
        let before = &segments[..end];
        let start = if before.last().is_none_or(|row| row.start < part.start()) {
            end
        } else if index + 1 == count {
            before.partition_point(|row| row.start < part.start())
        } else {
            before
                .iter()
                .rposition(|row| row.start < part.start())
                .map_or(0, |at| at + 1)
        };
        let base = segments.as_mut_ptr();
        // SAFETY: start <= end <= old, index < count, and old + count fits
        // the resident storage. Backward placement preserves the unread prefix.
        unsafe {
            if start < end {
                ptr::copy(base.add(start), base.add(start + index + 1), end - start);
            }
            base.add(start + index).write(part.start()..part.end());
        }
        end = start;
    }
    // SAFETY: every new position is either an initialized range or a moved suffix.
    unsafe { segments.set_len(old + count) };
    if count < parts.len() {
        Err(detail::Ranges::Ranges {
            current: old + count,
            additional: 1,
            capacity: segments.capacity(),
        })
    } else {
        Ok(())
    }
}

pub(super) fn append<'body, B: stream::Recv>(
    target: &mut Prepared<'body, B>,
    parts: &[Part],
    place: Placement,
    data: stream::Payload<'body, B>,
    layout: stream::Layout,
) -> Result<(), ranges::Error> {
    let Some(spans @ (last, prefix)) = parts.split_last() else {
        return Ok(());
    };
    if prefix.is_empty() && matches!(target, Prepared::Empty) {
        let payload = data.try_project(last.extent(layout))?;
        *target = Prepared::One(Piece::try_new(*last, place, payload)?);
        return Ok(());
    }
    if let Prepared::Many(pieces) = target {
        let count = parts.len();
        pieces
            .try_grow(count)
            .map_err(|error| stream::Capacity::Allocation {
                error,
                requested: count,
            })?;
        return fill(pieces, spans, place, data, layout);
    }
    let total = parts.len() + usize::from(matches!(target, Prepared::One(_)));
    let mut pieces = Vec::try_new(total).map_err(|error| stream::Capacity::Allocation {
        error,
        requested: total,
    })?;
    if let Prepared::One(piece) = mem::replace(target, Prepared::Empty) {
        // SAFETY: the reservation includes this existing owner.
        unsafe { alloc::raw::Vacant::new(&mut pieces) }.insert(piece);
    }
    let result = fill(&mut pieces, spans, place, data, layout);
    *target = Prepared::Many(pieces);
    result
}

fn fill<'body, B: stream::Recv>(
    pieces: &mut Vec<Piece<'body, B>>,
    (last, prefix): (&Part, &[Part]),
    place: Placement,
    data: stream::Payload<'body, B>,
    layout: stream::Layout,
) -> Result<(), ranges::Error> {
    for part in prefix {
        let payload = data.try_slice(part.extent(layout))?;
        let piece = Piece::try_new(*part, place, payload)?;
        // SAFETY: append reserved the complete slice; errors retain its initialized prefix.
        unsafe { alloc::raw::Vacant::new(pieces) }.insert(piece);
    }
    let payload = data.try_project(last.extent(layout))?;
    let piece = Piece::try_new(*last, place, payload)?;
    // SAFETY: the final slot of this same reservation consumes the original owner.
    unsafe { alloc::raw::Vacant::new(pieces) }.insert(piece);
    Ok(())
}
