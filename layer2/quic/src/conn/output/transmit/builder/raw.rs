use crate::conn::output::transmit::Admission;
use crate::proto::recovery::numbers;
use crate::wire::frame::ack::MIN_LEN;
use crate::wire::{frame, packet::kind, varint};
use o3::{alloc, buffer::write};
use std::time;

pub(in crate::conn::output::transmit) fn pooled_ack(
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
    // SAFETY: the writer covers exactly the selected header and ranges.
    let Ok(()) = unsafe { write_ack(ranges, selected, &mut out) };
    (commit, len)
}

pub(in crate::conn::output::transmit) unsafe fn ack<
    K: numbers::AckSpace,
    const DUE: bool,
    W: frame::raw::Writer<true> + AsRef<[u8]>,
>(
    spaces: &numbers::Spaces,
    now: time::Instant,
    out: &mut W,
    limit: usize,
) -> Result<numbers::AckCommit, W::ExactError> {
    let room = limit.saturating_sub(out.as_ref().len());
    let Some((ranges, spare, commit)) = spaces.ack_intent::<K, DUE>(now, room) else {
        return Ok(numbers::AckCommit::NONE);
    };
    let (selected, _) = ranges.additional.select::<false>(spare);
    // SAFETY: selection is bounded by the admitted packet suffix.
    unsafe { write_ack(ranges, selected, out)? };
    Ok(commit)
}

unsafe fn write_ack<W: frame::raw::Writer<true>>(
    ranges: numbers::AckView<'_>,
    selected: numbers::Count,
    out: &mut W,
) -> Result<(), W::ExactError> {
    let count = selected.get();
    // SAFETY: the header and each selected pair fit the admitted packet suffix.
    unsafe {
        out.write([
            &[frame::TYPE_ACK],
            ranges.largest.pack().as_ref(),
            ranges.delay.pack().as_ref(),
            varint::VarInt::from_u16(count).pack().as_ref(),
            ranges.first_range.pack().as_ref(),
        ])?;
        for (gap, range) in ranges.additional.take(usize::from(count)) {
            out.write([gap.pack().as_ref(), range.pack().as_ref()])?;
        }
    }
    Ok(())
}

/// # Safety
/// The original packet retains the admitted close extent within its u16 ceiling.
pub(in crate::conn::output::transmit) unsafe fn close<
    W: frame::raw::Writer<ExactError: Into<alloc::Error>>,
>(
    close: super::Close<'_>,
    out: &mut W,
) -> Result<(), Admission> {
    let (ty, kind, reason): (_, &[u8], &[u8]) = match close.reason {
        Some(reason) => (frame::TYPE_CONNECTION_CLOSE_APP, &[], reason),
        None => (frame::TYPE_CONNECTION_CLOSE, &[0], &[]),
    };
    let len = reason.len().min(
        close
            .room
            .get()
            .saturating_sub(varint::VarInt::width(reason.len())),
    );
    let reason = &reason[..len];
    let length = varint::VarInt::from_u16(len as u16);
    // SAFETY: the header and the truncated reason fit the same admitted suffix.
    unsafe {
        out.write([
            &[ty],
            close.code.pack().as_ref(),
            kind,
            length.pack().as_ref(),
            reason,
        ])
    }
    .map_err(|error| Admission::Payload {
        error: error.into(),
        requested: 1
            + usize::from(close.code.encoded_len())
            + kind.len()
            + usize::from(length.encoded_len())
            + len,
    })
}
