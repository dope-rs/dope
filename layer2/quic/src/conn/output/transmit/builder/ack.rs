use crate::proto::recovery::numbers;
use crate::wire::{
    frame::{self, ack::MIN_LEN},
    packet::kind,
    varint,
};
use o3::buffer::write;
use std::time;

pub(in crate::conn::output::transmit) fn pooled(
    spaces: &numbers::Spaces,
    now: time::Instant,
    front: &mut [u8],
    header: usize,
    limit: usize,
) -> (numbers::AckCommit, usize) {
    let end = front.len().saturating_sub(1);
    let room = limit.min(end.saturating_sub(header));
    if room < MIN_LEN {
        return (numbers::AckCommit::NONE, 0);
    }
    let Some((ranges, spare, commit)) = spaces.ack_intent::<kind::OneRtt, false>(now, room) else {
        return (numbers::AckCommit::NONE, 0);
    };
    let (selected, bytes) = ranges.additional.select::<true>(spare);
    let len = room - spare + bytes;
    let mut out = write::raw::Slice::new(&mut front[end - len..end]);
    write_ack(ranges, selected, &mut out);
    (commit, len)
}

pub(in crate::conn::output::transmit) fn write<
    K: numbers::AckSpace,
    const DUE: bool,
    W: frame::Writer,
>(
    spaces: &numbers::Spaces,
    now: time::Instant,
    out: &mut W,
    limit: usize,
) -> numbers::AckCommit {
    let room = limit.saturating_sub(out.as_ref().len());
    let Some((ranges, spare, commit)) = spaces.ack_intent::<K, DUE>(now, room) else {
        return numbers::AckCommit::NONE;
    };
    let (selected, _) = ranges.additional.select::<false>(spare);
    write_ack(ranges, selected, out);
    commit
}

fn write_ack<W: frame::Writer>(
    ranges: numbers::AckView<'_>,
    selected: numbers::Count,
    out: &mut W,
) {
    let count = selected.get();
    out.write([
        &[frame::TYPE_ACK],
        ranges.largest.pack().as_ref(),
        ranges.delay.pack().as_ref(),
        varint::VarInt::from_u16(count).pack().as_ref(),
        ranges.first_range.pack().as_ref(),
    ]);
    for (gap, range) in ranges.additional.take(usize::from(count)) {
        out.write([gap.pack().as_ref(), range.pack().as_ref()]);
    }
}
