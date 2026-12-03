use crate::conn::output::delivery;
use crate::conn::wire::path;
use crate::conn::wire::path::probe::Completion;
use crate::conn::{self, machine::storage::capacity};
use crate::wire::stream;
use o3::depot::array::Index;
use o3::depot::capacity::{Count, Reason};

pub(in crate::conn) mod encode;
pub(in crate::conn) mod journal;
pub(in crate::conn) mod kind;
pub(in crate::conn) mod owner;
pub(in crate::conn) mod probe;
pub(in crate::conn) mod revision;

pub(in crate::conn::output::control) enum Tag {}

use crate::conn::output::control::journal::storage::Set;
use crate::conn::output::control::probe::storage;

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
    pub(in crate::conn) storage: Set,
    pub(in crate::conn) probe: probe::State,
}

impl Pending {
    pub(in crate::conn) fn new(limit: capacity::Capacity<capacity::Control>) -> Self {
        Self {
            storage: Set::new(limit),
            probe: probe::State::new(),
        }
    }

    pub(in crate::conn) fn can_probe(&self) -> bool {
        self.probe.has_work() && self.storage.available().raw() != 0
    }

    pub(in crate::conn) fn validate(&mut self, token: [u8; 8]) -> Completion {
        let Some((index, probe)) = self
            .probe
            .challenges
            .ready()
            .iter()
            .enumerate()
            .find(|(_, probe)| probe.data == token && !matches!(probe.sent, probe::Sent::Pending))
        else {
            return Completion::Unmatched;
        };
        let mut control = probe.control;
        let path = probe.path;
        let expanded = matches!(probe.sent, probe::Sent::Expanded);
        // SAFETY: the same ready prefix and selected record remain unchanged.
        unsafe { storage::raw::remove::<_, _, true>(&mut self.probe.challenges, index) };
        self.storage.remove(&mut control);
        Completion::Accepted { path, expanded }
    }

    pub(in crate::conn) fn reconcile(&mut self, work: usize) -> Result<(), Admission> {
        let mut work = work.min(self.storage.available().get());
        while work != 0 {
            let split = &mut self.probe.response_controls;
            let index = split.ready.get();
            if index == split.values.len() {
                break;
            }
            // SAFETY: index is this owner's first initialized pending value.
            let pending = unsafe { split.values.get_unchecked_mut(index) };
            let record = delivery::Control::PathResponse(pending.key);
            pending.control = Some(self.storage.try_insert(record)?);
            split.ready = Count::new(split.ready.raw() + 1);
            work -= 1;
        }
        while work != 0 {
            let split = &mut self.probe.retirements;
            let index = split.ready.get();
            if index == split.values.len() {
                break;
            }
            let pending = unsafe { split.values.get_unchecked_mut(index) };
            let record = delivery::Control::RetireConnectionId(pending.0);
            pending.1 = Some(self.storage.try_insert(record)?);
            split.ready = Count::new(split.ready.raw() + 1);
            work -= 1;
        }
        while work != 0 {
            let split = &mut self.probe.challenges;
            let index = split.ready.get();
            if index == split.values.len() {
                break;
            }
            let pending = unsafe { split.values.get_unchecked_mut(index) };
            let record = match pending.path {
                Some(_) => delivery::Control::PathValidation(pending.key),
                None => delivery::Control::PathChallenge(pending.key),
            };
            pending.control = Some(self.storage.try_insert(record)?);
            split.ready = Count::new(split.ready.raw() + 1);
            work -= 1;
        }
        Ok(())
    }

    pub(in crate::conn) fn cancel<const TRACKED: usize>(
        &mut self,
        data: [u8; 8],
        effects: &mut conn::Effects<TRACKED>,
    ) {
        let owner = &mut self.probe.challenges;
        let Some((index, item)) = owner.iter().enumerate().find(|(_, item)| item.data == data)
        else {
            return;
        };
        if item.path.is_some() {
            return;
        }
        let mut control = item.control;
        // SAFETY: this unchanged owner supplied the initialized index.
        unsafe { storage::raw::remove::<_, _, false>(owner, index) };
        self.storage.remove(&mut control);
        effects.insert(conn::Effects::SCHEDULER);
    }

    pub(in crate::conn) fn abandon(&mut self, path: path::Key) {
        let owner = &mut self.probe.challenges;
        let mut end = owner.len();
        while end != 0 {
            // SAFETY: removal only moves entries at or after the selected index.
            let prefix = unsafe { owner.get_unchecked(..end) };
            let Some(index) = prefix.iter().rposition(|item| item.path == Some(path)) else {
                break;
            };
            let mut control = unsafe { prefix.get_unchecked(index) }.control;
            unsafe { storage::raw::remove::<_, _, false>(owner, index) };
            self.storage.remove(&mut control);
            end = index;
        }
    }

    pub(in crate::conn) fn has_output(&self) -> bool {
        self.probe
            .challenges
            .iter()
            .any(|item| item.control.is_none() || self.storage.is_queued(item.control))
            || self.probe.response_controls.iter().any(|response| {
                response.path.is_some()
                    && (response.control.is_none() || self.storage.is_queued(response.control))
            })
    }

    pub(in crate::conn) fn paths(&self) -> impl Iterator<Item = path::Key> + '_ {
        self.probe
            .response_controls
            .iter()
            .filter_map(|response| {
                self.storage
                    .is_queued(response.control)
                    .then_some(response.path)
                    .flatten()
            })
            .chain(self.probe.challenges.iter().filter_map(|item| {
                self.storage
                    .is_queued(item.control)
                    .then_some(item.path)
                    .flatten()
            }))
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
