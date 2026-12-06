use crate::conn;
use crate::conn::output::transmit::{Admission, builder::ack};
use crate::proto::recovery::numbers;
use crate::wire::{frame, varint};
use o3::alloc;
use std::time;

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
    let Some((ranges, commit)) = spaces.ack_intent::<K, DUE>(now) else {
        return Ok(numbers::AckCommit::NONE);
    };
    let largest = ranges.largest;
    let delay = ranges.delay;
    let first = ranges.first_range;
    let room = limit.saturating_sub(out.as_ref().len());
    let base = ack::base(largest, delay, first);
    if base > room {
        return Ok(numbers::AckCommit::NONE);
    }
    let selected = if room >= conn::MAX_GENERATED_ACK_FRAME_BYTES {
        ranges.additional.remaining()
    } else {
        ack::select(base, ranges.additional.clone(), room).0
    };

    let count = varint::VarInt::from_u16(selected.into_u16());
    // SAFETY: the header and each selected pair fit the admitted packet suffix.
    unsafe {
        out.write([
            &[frame::TYPE_ACK],
            largest.pack().as_ref(),
            delay.pack().as_ref(),
            count.pack().as_ref(),
            first.pack().as_ref(),
        ])?;
        for (gap, range) in ranges.additional.take(selected.len()) {
            out.write([gap.pack().as_ref(), range.pack().as_ref()])?;
        }
    }
    Ok(commit)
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
