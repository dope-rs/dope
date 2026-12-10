use crate::errors::detail;
use crate::{
    stream,
    wire::ranges::{
        self, MAX,
        inserts::Part,
        plan::{Piece, Placement, Prepared, Shadow},
    },
};
use o3::alloc::{self, VecExt as _};
use o3::buffer::bytes::Source;
use std::{
    iter,
    mem::{self, MaybeUninit},
    ops::Range,
    ptr,
};

pub(super) fn append<'body, B: stream::Recv>(
    target: &mut Prepared<'body, B>,
    mut parts: impl ExactSizeIterator<Item = Part>,
    place: Placement,
    data: Source<'body, B>,
    layout: stream::Layout,
) -> Result<(), ranges::Error> {
    let count = parts.len();
    let Some(mut last) = parts.next() else {
        return Ok(());
    };
    if count == 1 && matches!(target, Prepared::Empty) {
        let payload = last.extent(layout).try_project(data)?;
        *target = Prepared::One(Piece::try_new(last, place, payload)?);
        return Ok(());
    }
    if !matches!(target, Prepared::Many(_)) {
        let total = count + usize::from(matches!(target, Prepared::One(_)));
        let mut pieces = Vec::try_new(total).map_err(|error| stream::Capacity::Allocation {
            error,
            requested: total,
        })?;
        if let Prepared::One(piece) = mem::replace(target, Prepared::Empty) {
            // SAFETY: the reservation includes this existing piece.
            unsafe { alloc::raw::Vacant::new(&mut pieces) }.insert(piece);
        }
        *target = Prepared::Many(pieces);
    } else if let Prepared::Many(pieces) = target {
        pieces
            .try_grow(count)
            .map_err(|error| stream::Capacity::Allocation {
                error,
                requested: count,
            })?;
    }
    let Prepared::Many(pieces) = target else {
        unreachable!("pieces")
    };
    for next in parts {
        let part = mem::replace(&mut last, next);
        let payload = part.extent(layout).try_slice(&data)?;
        let piece = Piece::try_new(part, place, payload)?;
        // SAFETY: the original reservation covers this exact admitted frame.
        unsafe { alloc::raw::Vacant::new(pieces) }.insert(piece);
    }
    let payload = last.extent(layout).try_project(data)?;
    let piece = Piece::try_new(last, place, payload)?;
    // SAFETY: the last reserved slot consumes the original owner.
    unsafe { alloc::raw::Vacant::new(pieces) }.insert(piece);
    Ok(())
}

pub(crate) fn shadow<const N: usize, const W: usize>(
    rows: &mut [MaybeUninit<[usize; W]>; N],
) -> &mut Shadow {
    const {
        assert!(size_of::<Shadow>() <= size_of::<[MaybeUninit<[usize; W]>; N]>());
        assert!(align_of::<Shadow>() <= align_of::<[usize; W]>());
    }
    // SAFETY: every field permits uninitialized contents. The exclusive
    // workspace loan ends before resident bindings reuse these same rows.
    unsafe { &mut *rows.as_mut_ptr().cast::<Shadow>() }
}

pub(super) fn seed(shadow: &mut Shadow, input: impl Iterator<Item = Range<u64>>) -> usize {
    shadow
        .segments
        .iter_mut()
        .zip(input)
        .map(|(slot, span)| {
            slot.write(span);
        })
        .count()
}

pub(super) fn split(
    shadow: &mut Shadow,
    len: usize,
) -> (&[Range<u64>], &mut [MaybeUninit<Part>; MAX]) {
    // SAFETY: seed and merge establish this prefix; drain retains its live suffix.
    (
        unsafe { shadow.segments[..len].assume_init_ref() },
        &mut shadow.parts,
    )
}

pub(super) fn advance(shadow: &mut Shadow, len: &mut usize, next: &mut u64) {
    let (rows, _) = split(shadow, *len);
    let mut count = 0;
    for span in rows {
        if span.start > *next {
            break;
        }
        *next = (*next).max(span.end);
        count += 1;
    }
    if count != 0 {
        *len -= count;
        let base = shadow.segments.as_mut_ptr();
        // SAFETY: both overlapping ranges are within the original prefix.
        unsafe { ptr::copy(base.add(count), base, *len) };
    }
}

pub(super) fn merge(shadow: &mut Shadow, old: usize, count: usize) {
    // SAFETY: collection initialized count parts within the residual gap capacity.
    let parts = unsafe { shadow.parts[..count].assume_init_ref() };
    let mut end = old;
    for (index, part) in parts.iter().enumerate().rev() {
        // SAFETY: backward place leaves this original prefix initialized.
        let before = unsafe { shadow.segments[..end].assume_init_ref() };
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
        let base = shadow.segments.as_mut_ptr();
        // SAFETY: old + count <= MAX, and the initialized suffix moves
        // backward into its final positions before the gap is filled.
        unsafe {
            if start < end {
                ptr::copy(base.add(start), base.add(start + index + 1), end - start);
            }
            (*base.add(start + index)).write(part.start()..part.end());
        }
        end = start;
    }
}

pub(super) fn collect<'a>(
    parts: &'a mut [MaybeUninit<Part>; MAX],
    segments: &[Range<u64>],
    extent: Range<u64>,
    next: u64,
    limit: usize,
) -> Result<&'a [Part], detail::Ranges> {
    let mut slots = parts[..limit].iter_mut();
    let mut cursor = extent.start.max(next);
    let segments = if segments.last().is_none_or(|row| row.end <= cursor) {
        &[]
    } else if segments.first().is_some_and(|row| row.end <= cursor) {
        &segments[segments.partition_point(|row| row.end <= cursor)..]
    } else {
        segments
    };
    let mut compact = 0;
    let tail = extent.end..extent.end;
    for segment in segments.iter().chain(iter::once(&tail)) {
        if cursor >= extent.end {
            break;
        }
        if cursor < segment.start {
            let slot = slots.next().ok_or(detail::Ranges::Ranges {
                current: limit,
                additional: 1,
                capacity: limit,
            })?;
            let part = Part::new(extent.start, cursor..segment.start.min(extent.end), compact);
            compact = part.compact_end();
            slot.write(part);
        }
        cursor = cursor.max(segment.end);
    }
    let count = limit - slots.len();
    // SAFETY: each of the consumed slots contains the part written above.
    Ok(unsafe { parts[..count].assume_init_ref() })
}
