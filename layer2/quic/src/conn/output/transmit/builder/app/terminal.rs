use crate::conn::output::control::encode::Transaction;
use crate::conn::output::transmit;
use crate::conn::{self, life::status::phase};
use crate::wire::{frame, frame::close, stream::Initiator, varint};
use std::num::NonZero;

pub(in crate::conn::output::transmit) fn admit(
    close: &phase::Close,
    epoch: conn::Epoch,
    limit: NonZero<usize>,
) -> Option<(close::Code, usize)> {
    let code = match close {
        phase::Close::LocalApplication { error_code, .. } if epoch == conn::Epoch::Application => {
            close::Code::Application(*error_code)
        }
        phase::Close::LocalApplication { .. } => close::Code::Transport {
            error_code: conn::APPLICATION_ERROR,
            frame_type: varint::VarInt::ZERO,
        },
        phase::Close::LocalTransport(value) => close::Code::Transport {
            error_code: *value,
            frame_type: varint::VarInt::ZERO,
        },
        phase::Close::PeerApplication { .. } | phase::Close::PeerTransport { .. } => return None,
    };
    let fixed = 1 + usize::from(match code {
        close::Code::Application(value) => value.as_varint().encoded_len(),
        close::Code::Transport {
            error_code,
            frame_type,
        } => error_code.encoded_len() + frame_type.encoded_len(),
    });
    (fixed < limit.get()).then_some((code, fixed))
}

/// # Safety
/// The same native packet admitted this complete close extent within its u16 ceiling.
pub(in crate::conn::output::transmit) unsafe fn write_close<W: Transaction>(
    close: &phase::Close,
    local: Initiator,
    frames: &mut W,
    limit: NonZero<usize>,
    fixed: usize,
    code: close::Code,
    epoch: conn::Epoch,
) -> Result<(), transmit::Admission> {
    let limit = limit.get();
    let mut reason: &[u8] = match close {
        phase::Close::LocalApplication { reason, .. } if epoch == conn::Epoch::Application => {
            reason
        }
        _ => &[],
    };
    while fixed + varint::VarInt::width(reason.len()) + reason.len() > limit {
        let len = reason.len();
        let encoded = fixed + varint::VarInt::width(len) + len;
        reason = &reason[..len.saturating_sub((encoded - limit).max(1))];
    }
    let len = reason.len();
    // The same native ceiling bounds this already truncated reason by u16.
    let length = varint::VarInt::from_u16(len as u16);
    // SAFETY: the same reason truncation proves every encoded partial sum <= limit.
    unsafe { frame::write_close(frames, code, length, reason) }.map_err(|error| {
        transmit::Admission::Payload {
            error: error.into(),
            requested: fixed + varint::VarInt::width(len) + len,
        }
    })?;
    if epoch == conn::Epoch::Initial
        && matches!(local, Initiator::Client)
        && frames.as_ref().len() < limit
    {
        let padding = limit - frames.as_ref().len();
        // SAFETY: this exact initialized prefix retains the remainder up to limit.
        unsafe { frames.fill_exact(padding, frame::TYPE_PADDING) }.map_err(|error| {
            transmit::Admission::Payload {
                error: error.into(),
                requested: padding,
            }
        })?;
    }
    Ok(())
}
