use std::{mem, num};

use o3::base::num::bounded;

use crate::{
    conn,
    conn::output::control::ControlKey,
    conn::stream::state::receive::recv::map,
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

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::conn) struct Crypto {
    offset: u64,
    len: num::NonZero<usize>,
}

impl Crypto {
    pub(in crate::conn) fn new(offset: u64, len: usize) -> Option<Self> {
        let len = num::NonZero::<usize>::new(len)?;
        offset.checked_add(u64::try_from(len.get()).ok()?)?;
        Some(Self { offset, len })
    }

    pub(in crate::conn) const fn offset(self) -> u64 {
        self.offset
    }

    pub(in crate::conn) const fn len(self) -> usize {
        self.len.get()
    }

    pub(in crate::conn) fn end(self) -> u64 {
        self.offset + self.len.get() as u64
    }

    pub(in crate::conn) fn split(self, max: usize) -> Option<(Self, Option<Self>)> {
        let len = num::NonZero::new(max.min(self.len()))?;
        let prefix = Self {
            offset: self.offset,
            len,
        };
        let suffix = num::NonZero::new(self.len() - len.get()).map(|len| Self {
            offset: prefix.end(),
            len,
        });
        Some((prefix, suffix))
    }
}

const _: () = assert!(mem::size_of::<Control>() == 4 * mem::size_of::<u64>());
const _: () = assert!(mem::size_of::<Option<super::StreamKey>>() == mem::size_of::<u64>());
const _: () = assert!(mem::size_of::<Option<super::CryptoKey>>() == mem::size_of::<u64>());
