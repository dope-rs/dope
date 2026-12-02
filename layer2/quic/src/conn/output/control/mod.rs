use crate::conn::output::delivery;
use crate::conn::stream::resident::slot::store::recv::map;
use crate::conn::stream::state::transmit::queue;
use crate::conn::{self, machine::storage::capacity};
use crate::wire::{stream, varint};
use o3::base::num::bounded;
use o3::depot::array::Index;
use o3::depot::capacity::{Count, Reason};

mod blocked;

pub(in crate::conn) mod encode;
pub(in crate::conn) mod journal;
pub(in crate::conn) mod kind;
pub(in crate::conn) mod owner;
mod probe;
pub(in crate::conn::output) use probe::ControlKey;
pub(in crate::conn) mod revision;

pub(in crate::conn::output::control) enum Tag {}

use crate::conn::output::control::journal::storage;

const HANDSHAKE_DONE: u16 = 1 << 0;
const NEW_CONNECTION_ID: u16 = 1 << 1;
const RETIRE_CONNECTION_ID: u16 = 1 << 2;
const STOP_SENDING: u16 = 1 << 3;
const RESET_STREAM: u16 = 1 << 4;
const MAX_DATA: u16 = 1 << 5;
const MAX_STREAM_DATA: u16 = 1 << 6;
const MAX_STREAMS_BIDI: u16 = 1 << 7;
const MAX_STREAMS_UNI: u16 = 1 << 8;
pub(in crate::conn::output) const PATH_RESPONSE: u16 = 1 << 9;
pub(in crate::conn::output) const PATH_CHALLENGE: u16 = 1 << 10;
const LANE_COUNT: usize = 11;

pub(in crate::conn) const PREFIX: u16 = HANDSHAKE_DONE | NEW_CONNECTION_ID | RETIRE_CONNECTION_ID;
pub(in crate::conn) const SUFFIX: u16 = STOP_SENDING
    | RESET_STREAM
    | MAX_DATA
    | MAX_STREAM_DATA
    | MAX_STREAMS_BIDI
    | MAX_STREAMS_UNI
    | PATH_RESPONSE
    | PATH_CHALLENGE;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate::conn) struct Admission {
    pub(in crate::conn::output) records: Count,
    pub(in crate::conn::output) reason: Reason,
}

/// Pending controls and their generation-checked delivery state.
pub(in crate::conn) struct Pending {
    storage: storage::Set,
    handshake_done: Option<owner::Key<kind::Handshake>>,
    probe: probe::State,
}

impl Pending {
    pub(in crate::conn) fn new(limit: capacity::Capacity<capacity::Control>) -> Self {
        Self {
            storage: storage::Set::new(limit),
            handshake_done: None,
            probe: probe::State::new(),
        }
    }

    pub(in crate::conn) fn available(&self) -> Count {
        self.storage.available()
    }

    pub(in crate::conn) fn done_slots(&self) -> Count {
        Count::new(u32::from(self.storage.entry(self.handshake_done).is_none()))
    }

    pub(in crate::conn) fn try_done(&mut self) -> Result<(), Admission> {
        if let Some(owner) = self.handshake_done
            && self.storage.entry(Some(owner)).is_some()
        {
            return Ok(());
        }
        let owner = self.storage.try_insert(delivery::Control::HandshakeDone)?;
        self.handshake_done = Some(owner);
        Ok(())
    }

    pub(in crate::conn) fn remove<Kind>(&mut self, owner: &mut Option<owner::Key<Kind>>) {
        self.storage.remove(owner);
    }

    pub(in crate::conn) fn clear<Kind>(&mut self, signal: &mut owner::Signal<Kind>) {
        let mut owner = signal.owner();
        self.remove(&mut owner);
        signal.clear();
    }

    pub(in crate::conn) fn can_probe(&self) -> bool {
        self.has_probe_work() && self.available().raw() != 0
    }

    pub(in crate::conn) fn bytes(&self) -> usize {
        self.storage.bytes()
    }

    pub(in crate::conn) fn is_queued<K>(&self, owner: Option<owner::Key<K>>) -> bool {
        self.storage
            .entry(owner)
            .is_some_and(|entry| matches!(entry.status, storage::Status::Queued))
    }

    pub(in crate::conn) fn has_blocked<K>(&self, credit: &queue::Credit<K>) -> bool {
        match credit.blocked {
            None => self.available().raw() != 0,
            Some(owner) => self.is_queued(Some(owner)),
        }
    }

    pub(in crate::conn) fn is_empty(&self) -> bool {
        self.storage.bits == 0
    }

    pub(in crate::conn) fn has_sendable(&self) -> bool {
        self.storage.ready_bits & (PREFIX | SUFFIX) != 0
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum Lane {
    Done,
    NewCid,
    RetireCid,
    Stop,
    Reset,
    MaxData,
    MaxStreamData,
    MaxBidi,
    MaxUni,
    Response,
    Challenge,
}

impl Lane {
    #[inline]
    const fn index(self) -> Index<LANE_COUNT> {
        match self {
            Self::Done => Index::at::<0>(),
            Self::NewCid => Index::at::<1>(),
            Self::RetireCid => Index::at::<2>(),
            Self::Stop => Index::at::<3>(),
            Self::Reset => Index::at::<4>(),
            Self::MaxData => Index::at::<5>(),
            Self::MaxStreamData => Index::at::<6>(),
            Self::MaxBidi => Index::at::<7>(),
            Self::MaxUni => Index::at::<8>(),
            Self::Response => Index::at::<9>(),
            Self::Challenge => Index::at::<10>(),
        }
    }

    fn bind<T>(self, values: &[T; LANE_COUNT]) -> &T {
        self.index().get(values)
    }

    fn bind_mut<T>(self, values: &mut [T; LANE_COUNT]) -> &mut T {
        self.index().get_mut(values)
    }

    #[inline]
    const fn bit(self) -> u16 {
        1 << self.index().index()
    }

    fn from_bit(bit: u16) -> Option<Self> {
        Some(match bit {
            1 => Self::Done,
            2 => Self::NewCid,
            4 => Self::RetireCid,
            8 => Self::Stop,
            16 => Self::Reset,
            32 => Self::MaxData,
            64 => Self::MaxStreamData,
            128 => Self::MaxBidi,
            256 => Self::MaxUni,
            512 => Self::Response,
            1024 => Self::Challenge,
            _ => return None,
        })
    }
}

fn kind(record: delivery::Control) -> Option<Lane> {
    Some(match record {
        delivery::Control::HandshakeDone => Lane::Done,
        delivery::Control::NewConnectionId(_) => Lane::NewCid,
        delivery::Control::RetireConnectionId(_) => Lane::RetireCid,
        delivery::Control::StopSending(_, _) => Lane::Stop,
        delivery::Control::ResetStream(_, _, _) => Lane::Reset,
        delivery::Control::MaxData(_) => Lane::MaxData,
        delivery::Control::MaxStreamData(..) => Lane::MaxStreamData,
        delivery::Control::MaxStreams(stream::Direction::Bidi, _) => Lane::MaxBidi,
        delivery::Control::MaxStreams(stream::Direction::Uni, _) => Lane::MaxUni,
        delivery::Control::PathResponse(_) => Lane::Response,
        delivery::Control::PathChallenge(_) | delivery::Control::PathValidation(_) => {
            Lane::Challenge
        }
        delivery::Control::DataBlocked(_) | delivery::Control::StreamDataBlocked(_, _) => {
            return None;
        }
    })
}

const _: () = assert!(std::mem::size_of::<Option<owner::Key<kind::MaxData>>>() == 8);
const _: () = assert!(std::mem::size_of::<owner::Signal<kind::ResetStream>>() == 8);

impl Pending {
    pub(in crate::conn) fn set_stream(
        &mut self,
        owner: &mut Option<owner::Key<kind::StreamLimit>>,
        id: stream::Id,
        handle: map::Handle,
        limit: varint::VarInt,
    ) -> Result<(), journal::Error> {
        self.storage
            .revise(owner, delivery::Control::MaxStreamData(id, handle, limit))
    }

    pub(in crate::conn) fn set_streams(
        &mut self,
        owner: &mut Option<owner::Key<kind::MaxStreams>>,
        dir: stream::Direction,
        limit: bounded::U64<0, { conn::MAX_STREAM_COUNT }>,
    ) -> Result<(), journal::Error> {
        self.storage
            .revise(owner, delivery::Control::MaxStreams(dir, limit))
    }

    pub(in crate::conn) fn try_data(
        &mut self,
        owner: &mut Option<owner::Key<kind::MaxData>>,
        limit: varint::VarInt,
    ) -> Result<(), Admission> {
        self.storage
            .try_queue(owner, delivery::Control::MaxData(limit))
    }

    pub(in crate::conn) fn try_stream(
        &mut self,
        owner: &mut Option<owner::Key<kind::StreamLimit>>,
        id: stream::Id,
        handle: map::Handle,
        limit: varint::VarInt,
    ) -> Result<(), Admission> {
        self.storage
            .try_queue(owner, delivery::Control::MaxStreamData(id, handle, limit))
    }

    pub(in crate::conn) fn try_streams(
        &mut self,
        owner: &mut Option<owner::Key<kind::MaxStreams>>,
        dir: stream::Direction,
        limit: bounded::U64<0, { conn::MAX_STREAM_COUNT }>,
    ) -> Result<(), Admission> {
        self.storage
            .try_queue(owner, delivery::Control::MaxStreams(dir, limit))
    }
}
