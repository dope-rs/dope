use crate::conn;
use crate::conn::output::control::{kind, owner};
use crate::conn::output::delivery;
use crate::conn::wire::path;
use crate::conn::wire::path::probe::Error;
use crate::wire::varint;
use o3::depot::{array::copy, capacity};
use std::num::NonZero;

pub(super) mod split;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(in crate::conn) struct Key(NonZero<u64>);

impl Key {
    fn issue(next: NonZero<u64>, data: [u8; 8]) -> Result<(Self, NonZero<u64>), Error> {
        let after = next.checked_add(1).ok_or(Error::Keys { data, next })?;
        Ok((Self(next), after))
    }
}

/// A position selected in an original ready prefix; publication retains its owner.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate::conn) struct Position(pub(super) u8);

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
pub(super) enum Sent {
    Pending,
    Short,
    Expanded,
}

#[derive(Clone, Copy)]
pub(super) struct Entry<K, S = ()> {
    pub(super) key: Key,
    pub(super) data: [u8; 8],
    pub(super) control: Option<K>,
    pub(super) sent: S,
    pub(super) path: Option<path::Key>,
}

impl<K, S> Entry<K, S> {
    fn new(key: Key, data: [u8; 8], path: Option<path::Key>, sent: S) -> Self {
        Self {
            key,
            data,
            path,
            sent,
            control: None,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Retirement {
    sequence: varint::VarInt,
    control: Option<owner::Key<kind::RetireCid>>,
}

impl From<varint::VarInt> for Retirement {
    fn from(sequence: varint::VarInt) -> Self {
        Self {
            sequence,
            control: None,
        }
    }
}

pub(super) trait Pending {
    type Kind;
    fn record(&mut self) -> (delivery::Control, &mut Option<owner::Key<Self::Kind>>);
}

impl Pending for Retirement {
    type Kind = kind::RetireCid;
    fn record(&mut self) -> (delivery::Control, &mut Option<owner::Key<Self::Kind>>) {
        (
            delivery::Control::RetireConnectionId(self.sequence),
            &mut self.control,
        )
    }
}

impl Pending for Entry<owner::Key<kind::PathResponse>> {
    type Kind = kind::PathResponse;
    fn record(&mut self) -> (delivery::Control, &mut Option<owner::Key<Self::Kind>>) {
        (delivery::Control::PathResponse(self.key), &mut self.control)
    }
}

impl Pending for Entry<owner::Key<kind::Challenge>, Sent> {
    type Kind = kind::Challenge;
    fn record(&mut self) -> (delivery::Control, &mut Option<owner::Key<Self::Kind>>) {
        let record = match self.path {
            Some(_) => delivery::Control::PathValidation(self.key),
            None => delivery::Control::PathChallenge(self.key),
        };
        (record, &mut self.control)
    }
}

const RESET: u8 = 1;
const RETRY: u8 = 2;

pub struct State {
    pub(super) challenges:
        split::Split<Entry<owner::Key<kind::Challenge>, Sent>, { conn::MAX_PATH_TOKENS }>,
    pub(super) response_controls:
        split::Split<Entry<owner::Key<kind::PathResponse>>, { conn::MAX_PATH_TOKENS }>,
    pub(super) retirements: split::Split<Retirement, { conn::MAX_PENDING_RETIRE_CONNECTION_IDS }>,
    retired: u64,
    flags: u8,
    next_control_key: NonZero<u64>,
}

impl State {
    pub(super) fn new() -> Self {
        Self {
            challenges: split::Split::new(),
            response_controls: split::Split::new(),
            retirements: split::Split::new(),
            retired: 0,
            flags: 0,
            next_control_key: NonZero::<u64>::MIN,
        }
    }

    /// Ready-prefix admission already installed this retirement's owner.
    pub(super) fn ack_retire(&mut self, sequence: varint::VarInt) {
        self.retirements.acknowledge(sequence);
    }

    /// Keeps an inclusive no-reuse cutoff, including after retirement ACK.
    /// `entries` contains distinct known IDs and marks those kept by commit.
    pub(in crate::conn) fn try_retire(
        &mut self,
        through: varint::VarInt,
        entries: impl Iterator<Item = (varint::VarInt, bool)>,
    ) -> Result<(), capacity::Reason> {
        let end = self.retired.max(through.get());
        let mut retiring =
            copy::Vec::<varint::VarInt, { conn::MAX_PENDING_RETIRE_CONNECTION_IDS }>::new();
        for (sequence, keep) in entries {
            if keep
                || self
                    .retirements
                    .iter()
                    .any(|entry| entry.sequence == sequence)
            {
                continue;
            }
            retiring
                .vacancy()
                .ok_or(capacity::Reason::Full)?
                .insert(sequence);
        }
        if !retiring.is_empty() {
            self.retirements.try_extend(&retiring)?;
        }
        self.retired = end;
        Ok(())
    }

    pub(in crate::conn) fn record_reset(&mut self) {
        self.flags |= RESET;
    }

    pub(in crate::conn) fn record_retry(&mut self) {
        self.flags |= RETRY;
    }

    pub(in crate::conn) fn try_probe(
        &mut self,
        data: [u8; 8],
        path: Option<path::Key>,
    ) -> Result<(), Error> {
        for probe in self.challenges.iter() {
            if path.is_some() && probe.path == path && matches!(probe.sent, Sent::Pending) {
                return Ok(());
            }
            if probe.data == data {
                return Err(Error::Duplicate { data });
            }
        }
        self.challenges
            .try_append(&mut self.next_control_key, data, path, Sent::Pending)
    }

    pub(in crate::conn) fn try_pair(
        &mut self,
        data: [[u8; 8]; 2],
        paths: [path::Key; 2],
    ) -> Result<(), Error> {
        for (index, value) in data.iter().enumerate() {
            if data[..index].contains(value)
                || self.challenges.iter().any(|probe| probe.data == *value)
            {
                return Err(Error::Duplicate { data: *value });
            }
        }
        let (first, next) = Key::issue(self.next_control_key, data[0])?;
        let (second, after) = Key::issue(next, data[1])?;
        self.challenges
            .try_extend(&[
                Entry::new(first, data[0], Some(paths[0]), Sent::Pending),
                Entry::new(second, data[1], Some(paths[1]), Sent::Pending),
            ])
            .map_err(|reason| Error::Capacity {
                data: data[0],
                reason,
            })?;
        self.next_control_key = after;
        Ok(())
    }

    pub(in crate::conn) fn try_reply(
        &mut self,
        data: [u8; 8],
        path: Option<path::Key>,
    ) -> Result<(), Error> {
        if self
            .response_controls
            .iter()
            .any(|reply| reply.data == data && reply.path == path)
        {
            return Ok(());
        }
        self.response_controls
            .try_append(&mut self.next_control_key, data, path, ())
    }

    pub(in crate::conn) const fn next_key(&self) -> NonZero<u64> {
        self.next_control_key
    }

    pub(in crate::conn) const fn retired(&self) -> u64 {
        self.retired
    }

    pub fn is_reset(&self) -> bool {
        self.flags & RESET != 0
    }

    pub(in crate::conn) fn is_retry(&self) -> bool {
        self.flags & RETRY != 0
    }

    pub(in crate::conn) fn has_work(&self) -> bool {
        self.response_controls.has_pending()
            || self.retirements.has_pending()
            || self.challenges.has_pending()
    }

    pub(in crate::conn) fn has_path(&self, path: path::Key) -> bool {
        self.challenges.iter().any(|item| item.path == Some(path)) || self.has_response(path)
    }

    pub(in crate::conn) fn has_response(&self, path: path::Key) -> bool {
        self.response_controls
            .iter()
            .any(|response| response.path == Some(path))
    }
}

const _: () = assert!(std::mem::size_of::<Key>() == 8);
const _: () = assert!(std::mem::size_of::<State>() == 248);
