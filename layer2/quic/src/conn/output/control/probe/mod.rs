use crate::conn;
use crate::conn::output::control::{self, kind, owner};
use crate::conn::output::delivery;
use crate::conn::wire::path;
use crate::conn::wire::path::probe::{Completion, Error};
use crate::wire::varint;
use o3::depot::{array::copy, capacity};
use std::num::NonZero;

pub(super) mod raw;
mod storage;
mod view;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(in crate::conn) struct ControlKey(NonZero<u64>);

/// A position selected in an original ready prefix; publication retains its owner.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate::conn) struct Position(u8);

pub(in crate::conn) struct Encoded {
    pub(in crate::conn) data: [u8; 8],
    pub(in crate::conn) position: Position,
}

pub(in crate::conn) struct Relocated {
    from: Position,
    to: Position,
}

impl Relocated {
    pub(in crate::conn) fn apply(&self, position: &mut Position) {
        if *position == self.from {
            *position = self.to;
        }
    }
}

#[derive(Clone, Copy)]
enum Sent {
    Pending,
    Short,
    Expanded,
}

#[derive(Clone, Copy)]
struct Challenge {
    key: ControlKey,
    data: [u8; 8],
    control: Option<owner::Key<kind::Challenge>>,
    sent: Sent,
    path: Option<path::Key>,
}

#[derive(Clone, Copy)]
struct Reply {
    key: ControlKey,
    data: [u8; 8],
    control: Option<owner::Key<kind::PathResponse>>,
    path: Option<path::Key>,
}

#[derive(Clone, Copy)]
#[repr(transparent)]
struct Flags(u8);

impl Flags {
    const STATELESS_RESET_RECEIVED: u8 = 1 << 0;
    const RETRY_PROCESSED: u8 = 1 << 1;

    const fn new() -> Self {
        Self(0)
    }

    fn reset(&mut self) {
        self.0 |= Self::STATELESS_RESET_RECEIVED;
    }

    const fn is_reset(self) -> bool {
        self.0 & Self::STATELESS_RESET_RECEIVED != 0
    }

    fn retry(&mut self) {
        self.0 |= Self::RETRY_PROCESSED;
    }

    const fn is_retry(self) -> bool {
        self.0 & Self::RETRY_PROCESSED != 0
    }
}

pub(super) struct State {
    challenges: storage::Split<Challenge, { conn::MAX_PATH_TOKENS }>,
    response_controls: storage::Split<Reply, { conn::MAX_PATH_TOKENS }>,
    retirements: storage::Split<
        (varint::VarInt, Option<owner::Key<kind::RetireCid>>),
        { conn::MAX_PENDING_RETIRE_CONNECTION_IDS },
    >,
    retired: u64,
    flags: Flags,
    next_control_key: NonZero<u64>,
}

impl State {
    pub(super) fn new() -> Self {
        Self {
            challenges: storage::Split::new(),
            response_controls: storage::Split::new(),
            retirements: storage::Split::new(),
            retired: 0,
            flags: Flags::new(),
            next_control_key: NonZero::<u64>::MIN,
        }
    }

    fn key(next: NonZero<u64>) -> Option<(ControlKey, NonZero<u64>)> {
        Some((ControlKey(next), next.checked_add(1)?))
    }

    /// Ready-prefix admission already installed this retirement's owner.
    pub(super) fn ack_retire(&mut self, sequence: varint::VarInt) {
        if let Some(index) = self
            .retirements
            .ready()
            .iter()
            .position(|entry| entry.0 == sequence)
        {
            // SAFETY: this original ready prefix selected the unchanged index.
            unsafe { storage::raw::remove::<_, _, true>(&mut self.retirements, index) };
        }
    }
}

impl control::Pending {
    pub(in crate::conn) fn validate_probe(&mut self, token: [u8; 8]) -> Completion {
        let Some((index, probe)) = self
            .probe
            .challenges
            .ready()
            .iter()
            .enumerate()
            .find(|(_, probe)| probe.data == token && !matches!(probe.sent, Sent::Pending))
        else {
            return Completion::Unmatched;
        };
        let mut control = probe.control;
        let path = probe.path;
        let expanded = matches!(probe.sent, Sent::Expanded);
        // SAFETY: the same ready prefix and selected record remain unchanged.
        unsafe { storage::raw::remove::<_, _, true>(&mut self.probe.challenges, index) };
        self.storage.remove(&mut control);
        Completion::Accepted { path, expanded }
    }

    /// Keeps an inclusive no-reuse cutoff, including after retirement ACK.
    /// `entries` contains distinct known IDs and marks those kept by commit.
    pub(in crate::conn) fn try_retire_ids(
        &mut self,
        through: varint::VarInt,
        entries: impl Iterator<Item = (varint::VarInt, bool)>,
    ) -> Result<(), capacity::Reason> {
        let end = self.probe.retired.max(through.get());
        let mut retiring =
            copy::Vec::<varint::VarInt, { conn::MAX_PENDING_RETIRE_CONNECTION_IDS }>::new();
        for (sequence, keep) in entries {
            if keep
                || self
                    .probe
                    .retirements
                    .iter()
                    .any(|entry| entry.0 == sequence)
            {
                continue;
            }
            retiring
                .vacancy()
                .ok_or(capacity::Reason::Full)?
                .insert(sequence);
        }
        if retiring.is_empty() {
            self.probe.retired = end;
            return Ok(());
        }
        let values = &mut self.probe.retirements.values;
        if let Some(next) = values.try_grow(retiring.len())? {
            // SAFETY: the complete group retained this unchanged owner.
            unsafe { storage::raw::replace(values, next) };
        }
        for &sequence in retiring.iter() {
            // SAFETY: the same group admission retains every appended vacancy.
            unsafe { storage::raw::push(values, (sequence, None)) };
        }
        self.probe.retired = end;
        Ok(())
    }

    pub(in crate::conn) fn record_reset(&mut self) {
        self.probe.flags.reset();
    }

    pub(in crate::conn) fn record_retry(&mut self) {
        self.probe.flags.retry();
    }

    pub(in crate::conn) fn reconcile_probes(
        &mut self,
        work: usize,
    ) -> Result<(), control::Admission> {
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
            split.ready = capacity::Count::new(split.ready.raw() + 1);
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
            split.ready = capacity::Count::new(split.ready.raw() + 1);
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
            split.ready = capacity::Count::new(split.ready.raw() + 1);
            work -= 1;
        }
        Ok(())
    }

    pub(in crate::conn) fn try_probe(
        &mut self,
        data: [u8; 8],
        path: Option<path::Key>,
    ) -> Result<(), Error> {
        if self.probe.challenges.iter().any(|probe| probe.data == data) {
            return Err(Error::Duplicate { data });
        }
        let values = &mut self.probe.challenges.values;
        let spare = values
            .try_grow(1)
            .map_err(|reason| Error::Capacity { data, reason })?;
        let next = self.probe.next_control_key;
        let Some((key, after)) = State::key(next) else {
            return Err(Error::Keys { data, next });
        };
        self.probe.next_control_key = after;
        if let Some(next) = spare {
            unsafe { storage::raw::replace(values, next) };
        }
        unsafe {
            storage::raw::push(
                values,
                Challenge {
                    key,
                    data,
                    control: None,
                    sent: Sent::Pending,
                    path,
                },
            )
        };
        Ok(())
    }

    pub(in crate::conn) fn try_probe_pair(
        &mut self,
        data: [[u8; 8]; 2],
        paths: [path::Key; 2],
    ) -> Result<(), Error> {
        for (index, value) in data.iter().enumerate() {
            if data[..index].contains(value)
                || self
                    .probe
                    .challenges
                    .iter()
                    .any(|probe| probe.data == *value)
            {
                return Err(Error::Duplicate { data: *value });
            }
        }
        let next = self.probe.next_control_key;
        let Some((first, next)) = State::key(next) else {
            return Err(Error::Keys {
                data: data[0],
                next,
            });
        };
        let Some((second, after)) = State::key(next) else {
            return Err(Error::Keys {
                data: data[1],
                next,
            });
        };
        let values = &mut self.probe.challenges.values;
        let spare = values.try_grow(2).map_err(|reason| Error::Capacity {
            data: data[0],
            reason,
        })?;
        if let Some(next) = spare {
            unsafe { storage::raw::replace(values, next) };
        }
        // SAFETY: the whole pair retains two vacancies in this unchanged owner.
        unsafe {
            storage::raw::push(
                values,
                Challenge {
                    key: first,
                    data: data[0],
                    control: None,
                    sent: Sent::Pending,
                    path: Some(paths[0]),
                },
            );
            storage::raw::push(
                values,
                Challenge {
                    key: second,
                    data: data[1],
                    control: None,
                    sent: Sent::Pending,
                    path: Some(paths[1]),
                },
            );
        }
        self.probe.next_control_key = after;
        Ok(())
    }

    #[inline(never)]
    pub(in crate::conn) fn queue_reply(&mut self, data: [u8; 8], path: Option<path::Key>) -> bool {
        if self
            .probe
            .response_controls
            .iter()
            .any(|reply| reply.data == data && reply.path == path)
        {
            return true;
        }
        let values = &mut self.probe.response_controls.values;
        let Ok(spare) = values.try_grow(1) else {
            return false;
        };
        let Some((key, after)) = State::key(self.probe.next_control_key) else {
            return false;
        };
        self.probe.next_control_key = after;
        if let Some(next) = spare {
            unsafe { storage::raw::replace(values, next) };
        }
        unsafe {
            storage::raw::push(
                values,
                Reply {
                    key,
                    data,
                    control: None,
                    path,
                },
            )
        };
        true
    }
}

const _: () = assert!(std::mem::size_of::<ControlKey>() == 8);
const _: () = assert!(std::mem::size_of::<State>() == 248);
const _: () = assert!(std::mem::size_of::<Flags>() == 1);
