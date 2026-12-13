use crate::{
    conn::{self, life::status::phase, wire::path},
    wire::{
        frame,
        packet::{self, header, header::widths, kind},
        varint,
    },
};

use std::num::NonZero;

pub(super) mod ack;

pub(in crate::conn::output::transmit) fn limit_for<K: kind::Long>(
    path: &path::State,
    max: usize,
    pn_len: u8,
) -> usize {
    let peer = path.peer.id().len();
    let local = path.local.cid().len();
    if K::TYPE == packet::LONG_INITIAL {
        initial_for(peer, local, path.origin.initial().len(), max, pn_len)
    } else {
        let fixed = 1 + 4 + 1 + peer + 1 + local + usize::from(pn_len);
        long_limit::<K>(fixed, max, pn_len)
    }
}

fn long_limit<K: kind::Long>(fixed: usize, max: usize, pn_len: u8) -> usize {
    let minimum = K::MIN_LENGTH_WIDTH.into_usize();
    let payload = max.saturating_sub(fixed + conn::TAG_LEN + minimum);
    let length = usize::from(pn_len) + payload + conn::TAG_LEN;
    let width = varint::VarInt::width(length).max(minimum);
    max.saturating_sub(fixed + conn::TAG_LEN + width)
}

pub(in crate::conn) fn initial_for(
    peer: usize,
    local: usize,
    token: usize,
    max: usize,
    pn_len: u8,
) -> usize {
    let fixed =
        1 + 4 + 1 + peer + 1 + local + varint::VarInt::width(token) + token + usize::from(pn_len);
    long_limit::<kind::Initial>(fixed, max, pn_len)
}

pub(in crate::conn::output::transmit) fn short_for(
    max: usize,
    head: usize,
    width: widths::Width,
) -> usize {
    let limit = max.saturating_sub(head + conn::TAG_LEN);
    if limit < header::Payload::new(1, width).get() {
        0
    } else {
        limit
    }
}

pub(in crate::conn::output::transmit) struct Close<'a> {
    code: varint::VarInt,
    reason: Option<&'a [u8]>,
    room: NonZero<usize>,
}

impl<'a> Close<'a> {
    pub(in crate::conn::output::transmit) fn admit(
        close: &'a phase::Close,
        epoch: conn::Epoch,
        limit: NonZero<usize>,
    ) -> Option<Self> {
        let (code, reason) = match close {
            phase::Close::LocalApplication {
                error_code: code,
                reason,
            } if epoch == conn::Epoch::Application => (*code.as_varint(), Some(reason.as_slice())),
            phase::Close::LocalApplication { .. } => (conn::APPLICATION_ERROR, None),
            phase::Close::LocalTransport(code) => (*code, None),
            phase::Close::PeerApplication { .. } | phase::Close::PeerTransport { .. } => {
                return None;
            }
        };
        let head = 1 + usize::from(code.encoded_len()) + usize::from(reason.is_none());
        let room = NonZero::new(limit.get().checked_sub(head)?)?;
        Some(Self { code, reason, room })
    }

    pub(super) fn write<W: frame::Writer>(self, out: &mut W) {
        let (ty, kind, reason): (_, &[u8], &[u8]) = match self.reason {
            Some(reason) => (frame::TYPE_CONNECTION_CLOSE_APP, &[], reason),
            None => (frame::TYPE_CONNECTION_CLOSE, &[0], &[]),
        };
        let len = reason.len().min(
            self.room
                .get()
                .saturating_sub(varint::VarInt::width(reason.len())),
        );
        let reason = &reason[..len];
        let length = varint::VarInt::from_u16(len as u16);
        out.write([
            &[ty],
            self.code.pack().as_ref(),
            kind,
            length.pack().as_ref(),
            reason,
        ])
    }
}
