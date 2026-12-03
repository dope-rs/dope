use crate::conn;
use crate::conn::output::control::{kind, owner};
use crate::conn::wire::path;
use crate::conn::wire::path::probe::Error;
use crate::wire::varint;
use o3::depot::{array::copy, capacity};
use std::num::NonZero;

pub(super) mod raw;
pub(super) mod storage;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(in crate::conn) struct ControlKey(NonZero<u64>);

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
pub(super) struct Challenge {
    pub(super) key: ControlKey,
    pub(super) data: [u8; 8],
    pub(super) control: Option<owner::Key<kind::Challenge>>,
    pub(super) sent: Sent,
    pub(super) path: Option<path::Key>,
}

#[derive(Clone, Copy)]
pub(super) struct Reply {
    pub(super) key: ControlKey,
    pub(super) data: [u8; 8],
    pub(super) control: Option<owner::Key<kind::PathResponse>>,
    pub(super) path: Option<path::Key>,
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

pub(in crate::conn) struct State {
    pub(super) challenges: storage::Split<Challenge, { conn::MAX_PATH_TOKENS }>,
    pub(super) response_controls: storage::Split<Reply, { conn::MAX_PATH_TOKENS }>,
    pub(super) retirements: storage::Split<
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
            if keep || self.retirements.iter().any(|entry| entry.0 == sequence) {
                continue;
            }
            retiring
                .vacancy()
                .ok_or(capacity::Reason::Full)?
                .insert(sequence);
        }
        if retiring.is_empty() {
            self.retired = end;
            return Ok(());
        }
        let values = &mut self.retirements.values;
        if let Some(next) = values.try_grow(retiring.len())? {
            // SAFETY: the complete group retained this unchanged owner.
            unsafe { storage::raw::replace(values, next) };
        }
        for &sequence in retiring.iter() {
            // SAFETY: the same group admission retains every appended vacancy.
            unsafe { storage::raw::push(values, (sequence, None)) };
        }
        self.retired = end;
        Ok(())
    }

    pub(in crate::conn) fn record_reset(&mut self) {
        self.flags.reset();
    }

    pub(in crate::conn) fn record_retry(&mut self) {
        self.flags.retry();
    }

    pub(in crate::conn) fn try_probe(
        &mut self,
        data: [u8; 8],
        path: Option<path::Key>,
    ) -> Result<(), Error> {
        if self.challenges.iter().any(|probe| probe.data == data) {
            return Err(Error::Duplicate { data });
        }
        let values = &mut self.challenges.values;
        let spare = values
            .try_grow(1)
            .map_err(|reason| Error::Capacity { data, reason })?;
        let next = self.next_control_key;
        let Some((key, after)) = State::key(next) else {
            return Err(Error::Keys { data, next });
        };
        self.next_control_key = after;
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
        let next = self.next_control_key;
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
        let values = &mut self.challenges.values;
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
        let values = &mut self.response_controls.values;
        let spare = match values.try_grow(1) {
            Ok(spare) => spare,
            Err(reason) => return Err(Error::Capacity { data, reason }),
        };
        let next = self.next_control_key;
        let Some((key, after)) = State::key(next) else {
            return Err(Error::Keys { data, next });
        };
        self.next_control_key = after;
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
        Ok(())
    }

    pub(in crate::conn) const fn next_key(&self) -> NonZero<u64> {
        self.next_control_key
    }

    pub(in crate::conn) const fn retired(&self) -> u64 {
        self.retired
    }

    pub(in crate::conn) fn is_reset(&self) -> bool {
        self.flags.is_reset()
    }

    pub(in crate::conn) fn is_retry(&self) -> bool {
        self.flags.is_retry()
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

const _: () = assert!(std::mem::size_of::<ControlKey>() == 8);
const _: () = assert!(std::mem::size_of::<State>() == 248);
const _: () = assert!(std::mem::size_of::<Flags>() == 1);
