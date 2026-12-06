use crate::conn::output::delivery;
use crate::conn::wire::path;
use crate::conn::wire::path::probe::Completion;
use crate::conn::{self, life::options::capacity};
use crate::wire::stream;
use o3::depot::array::Index;
use o3::depot::capacity::{Count, Reason};

pub(in crate::conn) mod encode;
pub(in crate::conn) mod journal;
pub(in crate::conn) mod kind;
pub(in crate::conn) mod owner;
pub mod probe;
pub(in crate::conn) mod revision;

pub(in crate::conn::output::control) enum Tag {}

use crate::conn::output::control::journal::storage::Set;

const LANE_COUNT: usize = 11;

pub(in crate::conn::output) const PATH_RESPONSE: u16 = Lane::RESPONSE.bit();
pub(in crate::conn::output) const PATH_CHALLENGE: u16 = Lane::CHALLENGE.bit();
pub(in crate::conn) const PREFIX: u16 =
    Lane::DONE.bit() | Lane::NEW_CID.bit() | Lane::RETIRE_CID.bit();
pub(in crate::conn) const SUFFIX: u16 = ((1 << LANE_COUNT) - 1) & !PREFIX;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate::conn) struct Admission {
    pub(in crate::conn::output) records: Count,
    pub(in crate::conn::output) reason: Reason,
}

/// Pending controls and their generation-checked delivery state.
pub struct State {
    pub(in crate::conn) storage: Set,
    pub probe: probe::State,
}

impl State {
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
        self.probe.challenges.validate(&mut self.storage, token)
    }

    pub(in crate::conn) fn reconcile(&mut self, work: usize) -> Result<(), Admission> {
        let mut work = work.min(self.storage.available().get());
        self.probe
            .response_controls
            .reconcile(&mut self.storage, &mut work)?;
        self.probe
            .retirements
            .reconcile(&mut self.storage, &mut work)?;
        self.probe
            .challenges
            .reconcile(&mut self.storage, &mut work)
    }

    pub(in crate::conn) fn cancel<const TRACKED: usize>(
        &mut self,
        data: [u8; 8],
        effects: &mut conn::Effects<TRACKED>,
    ) {
        self.probe
            .challenges
            .cancel(&mut self.storage, data, effects);
    }

    pub(in crate::conn) fn abandon(&mut self, path: path::Key) {
        self.probe.challenges.abandon(&mut self.storage, path);
    }

    pub fn has_output(&self) -> bool {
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
struct Lane(Index<LANE_COUNT>);

impl Lane {
    const DONE: Self = Self(Index::at::<0>());
    const NEW_CID: Self = Self(Index::at::<1>());
    const RETIRE_CID: Self = Self(Index::at::<2>());
    const STOP: Self = Self(Index::at::<3>());
    const RESET: Self = Self(Index::at::<4>());
    const MAX_DATA: Self = Self(Index::at::<5>());
    const MAX_STREAM_DATA: Self = Self(Index::at::<6>());
    const MAX_BIDI: Self = Self(Index::at::<7>());
    const MAX_UNI: Self = Self(Index::at::<8>());
    const RESPONSE: Self = Self(Index::at::<9>());
    const CHALLENGE: Self = Self(Index::at::<10>());

    fn bind<T>(self, values: &[T; LANE_COUNT]) -> &T {
        self.0.get(values)
    }

    fn bind_mut<T>(self, values: &mut [T; LANE_COUNT]) -> &mut T {
        self.0.get_mut(values)
    }

    const fn bit(self) -> u16 {
        1 << self.0.index()
    }

    /// The ready iterator extracts one set bit before selecting its chain.
    fn from_bit(bit: u16) -> Option<Self> {
        Index::new(bit.trailing_zeros() as usize).map(Self)
    }
}

fn kind(record: delivery::Control) -> Option<Lane> {
    Some(match record {
        delivery::Control::HandshakeDone => Lane::DONE,
        delivery::Control::NewConnectionId(_) => Lane::NEW_CID,
        delivery::Control::RetireConnectionId(_) => Lane::RETIRE_CID,
        delivery::Control::StopSending(_, _) => Lane::STOP,
        delivery::Control::ResetStream(_, _, _) => Lane::RESET,
        delivery::Control::MaxData(_) => Lane::MAX_DATA,
        delivery::Control::MaxStreamData(..) => Lane::MAX_STREAM_DATA,
        delivery::Control::MaxStreams(stream::Direction::Bidi, _) => Lane::MAX_BIDI,
        delivery::Control::MaxStreams(stream::Direction::Uni, _) => Lane::MAX_UNI,
        delivery::Control::PathResponse(_) => Lane::RESPONSE,
        delivery::Control::PathChallenge(_) | delivery::Control::PathValidation(_) => {
            Lane::CHALLENGE
        }
        delivery::Control::DataBlocked(_) | delivery::Control::StreamDataBlocked(_, _) => {
            return None;
        }
    })
}

const _: () = assert!(std::mem::size_of::<Option<owner::Key<kind::MaxData>>>() == 8);
const _: () = assert!(std::mem::size_of::<owner::Signal>() == 8);
