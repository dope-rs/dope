use crate::{
    conn::{self, wire::path},
    wire::{
        packet::{self, header, header::widths, kind},
        varint,
    },
};

pub(in crate::conn) mod ack;
pub(super) mod app;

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
