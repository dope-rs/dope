use std::time;

use crate::proto::recovery::numbers::{self, count};
use crate::{
    conn,
    wire::{frame, varint},
};

fn base(largest: varint::VarInt, delay: varint::VarInt, first: varint::VarInt) -> usize {
    1usize
        + usize::from(largest.encoded_len())
        + usize::from(delay.encoded_len())
        + usize::from(varint::VarInt::ZERO.encoded_len())
        + usize::from(first.encoded_len())
}

fn select(base: usize, ranges: numbers::Iter<'_>, room: usize) -> (count::Count, usize) {
    let mut encoded = base;
    let mut selected = count::Count::ZERO;
    for (gap, range) in ranges {
        let next = selected.advance();
        let old_len = varint::VarInt::from_u16(selected.into_u16()).encoded_len();
        let new_len = varint::VarInt::from_u16(next.into_u16()).encoded_len();
        let size = encoded - usize::from(old_len)
            + usize::from(new_len)
            + usize::from(gap.encoded_len())
            + usize::from(range.encoded_len());
        if size > room {
            break;
        }
        selected = next;
        encoded = size;
    }
    (selected, encoded)
}

pub(in crate::conn::output::transmit) fn minimum<K: numbers::AckSpace, const DUE: bool>(
    spaces: &numbers::Spaces,
    now: time::Instant,
) -> Option<usize> {
    let (ranges, _) = spaces.ack_intent::<K, DUE>(now)?;
    Some(base(ranges.largest, ranges.delay, ranges.first_range))
}

pub(in crate::conn::output::transmit) fn encoded_len<K: numbers::AckSpace, const DUE: bool>(
    spaces: &numbers::Spaces,
    now: time::Instant,
    limit: usize,
) -> Option<usize> {
    let (ranges, _) = spaces.ack_intent::<K, DUE>(now)?;
    let base = base(ranges.largest, ranges.delay, ranges.first_range);
    (base <= limit).then(|| select(base, ranges.additional, limit).1)
}

pub(in crate::conn::output::transmit) unsafe fn append<
    K: numbers::AckSpace,
    const DUE: bool,
    W: frame::raw::Writer<true> + AsRef<[u8]>,
>(
    spaces: &numbers::Spaces,
    now: time::Instant,
    out: &mut W,
    limit: usize,
) -> Result<numbers::AckCommit, W::ExactError> {
    let Some((ranges, commit)) = spaces.ack_intent::<K, DUE>(now) else {
        return Ok(numbers::AckCommit::NONE);
    };
    let largest = ranges.largest;
    let delay = ranges.delay;
    let first = ranges.first_range;
    let room = limit.saturating_sub(out.as_ref().len());
    let base = base(largest, delay, first);
    if base > room {
        return Ok(numbers::AckCommit::NONE);
    }
    let selected = if room >= conn::MAX_GENERATED_ACK_FRAME_BYTES {
        ranges.additional.remaining()
    } else {
        select(base, ranges.additional.clone(), room).0
    };

    // SAFETY: select admitted the exact ranges in this unchanged output;
    // every header/pair partial sum is no larger than their admitted total.
    unsafe {
        frame::Frame::write_ack::<true, _>(
            out,
            largest,
            delay,
            first,
            varint::VarInt::from_u16(selected.into_u16()),
            ranges.additional.take(selected.len()),
        )
    }?;
    Ok(commit)
}
