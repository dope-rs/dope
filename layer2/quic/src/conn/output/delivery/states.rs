use std::mem;

use o3::base::num::bounded;

use crate::{
    conn,
    conn::output::control::ControlKey,
    conn::stream::resident::slot::store::recv::map,
    conn::wire::path::local,
    errors,
    wire::{stream, varint},
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::conn) enum Control {
    HandshakeDone,
    NewConnectionId(local::Announcement),
    RetireConnectionId(varint::VarInt),
    StopSending(stream::Id, errors::Code),
    ResetStream(stream::Id, errors::Code, varint::VarInt),
    MaxData(varint::VarInt),
    MaxStreamData(stream::Id, map::Handle, varint::VarInt),
    MaxStreams(
        stream::Direction,
        bounded::U64<0, { conn::MAX_STREAM_COUNT }>,
    ),
    PathResponse(ControlKey),
    /// Application-requested challenge, retransmitted by ordinary PTO/loss.
    PathChallenge(ControlKey),
    /// Candidate-path probe, replaced with fresh entropy by the path deadline.
    PathValidation(ControlKey),
    DataBlocked(varint::VarInt),
    StreamDataBlocked(stream::Id, varint::VarInt),
}

const _: () = assert!(mem::size_of::<Control>() == 4 * mem::size_of::<u64>());
const _: () = assert!(mem::size_of::<Option<super::StreamKey>>() == mem::size_of::<u64>());
const _: () = assert!(mem::size_of::<Option<super::CryptoKey>>() == mem::size_of::<u64>());
