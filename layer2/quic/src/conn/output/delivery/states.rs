use crate::conn::stream::state::transmit::log::NodeTag;
use crate::conn::wire::crypto::tx::stores;
use o3::depot::arena::slab::key;
use std::mem;

use o3::base::num::bounded;

use crate::{
    conn,
    conn::output::control::probe::Key,
    conn::stream::resident::slot::store::recv::map,
    conn::wire::path::local,
    errors,
    wire::{stream, varint},
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::conn) enum Control {
    HandshakeDone,
    NewToken,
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
    PathResponse(Key),
    PathChallenge(Key),
    /// Candidate-path probe, replaced with fresh entropy by the path deadline.
    PathValidation(Key),
    DataBlocked(varint::VarInt),
    StreamDataBlocked(stream::Id, varint::VarInt),
}

const _: () = assert!(mem::size_of::<Control>() == 4 * mem::size_of::<u64>());
const _: () = assert!(mem::size_of::<Option<key::Handle<NodeTag>>>() == mem::size_of::<u64>());
const _: () = assert!(mem::size_of::<Option<stores::Key>>() == mem::size_of::<u64>());
