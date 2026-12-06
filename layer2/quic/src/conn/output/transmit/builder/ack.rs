use std::time;

use crate::proto::recovery::numbers::{self, count};
use crate::wire::varint;

pub(super) fn base(largest: varint::VarInt, delay: varint::VarInt, first: varint::VarInt) -> usize {
    1usize
        + usize::from(largest.encoded_len())
        + usize::from(delay.encoded_len())
        + usize::from(varint::VarInt::ZERO.encoded_len())
        + usize::from(first.encoded_len())
}

pub(super) fn select(base: usize, ranges: numbers::Iter<'_>, room: usize) -> (count::Count, usize) {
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
