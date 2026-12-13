mod cells;

use crate::conn;
use crate::conn::output::control::{self, journal::storage::Set, kind, owner, probe};
use crate::conn::wire::path;
use crate::conn::wire::path::probe::{Completion, Error};
use crate::proto::recovery::pmtud;
use crate::wire::varint::VarInt;
use cells::Cells;
use o3::depot::capacity;
use std::{num::NonZero, ops};

/// The initialized records include a prefix already published to the control journal.
pub(in crate::conn::output::control) struct Split<T: Copy, const MAX: usize> {
    values: Cells<T>,
}

impl<T: Copy, const MAX: usize> Split<T, MAX> {
    pub(super) const fn new() -> Self {
        const { assert!(MAX <= u32::MAX as usize) };
        Self {
            values: Cells::new(),
        }
    }

    pub(super) fn try_extend<U: Copy>(&mut self, rows: &[U]) -> Result<(), capacity::Reason>
    where
        T: From<U>,
    {
        let spill = self.values.try_spill::<MAX>(rows.len())?;
        self.values.append(spill, rows);
        Ok(())
    }

    pub(in crate::conn::output::control) fn ready(&self) -> &[T] {
        let (ready, values) = self.values.parts();
        &values[..ready.get()]
    }

    pub(super) fn has_pending(&self) -> bool {
        let (ready, values) = self.values.parts();
        ready.get() != values.len()
    }

    pub(in crate::conn::output::control) fn reconcile(
        &mut self,
        set: &mut Set,
        work: &mut usize,
    ) -> Result<(), control::Admission>
    where
        T: probe::Pending,
    {
        if *work == 0 {
            return Ok(());
        }
        let (ready, values) = self.values.parts_mut();
        let pending = &mut values[ready.get()..];
        let count = (*work).min(pending.len());
        set.publish(&mut pending[..count], ready)?;
        *work -= count;
        Ok(())
    }
}

impl<T: Copy, const MAX: usize> ops::Deref for Split<T, MAX> {
    type Target = [T];
    fn deref(&self) -> &[T] {
        self.values.parts().1
    }
}

impl<K: Copy, S: Copy, const MAX: usize> Split<probe::Entry<K, S>, MAX> {
    pub(super) fn try_append(
        &mut self,
        next: &mut NonZero<u64>,
        data: [u8; 8],
        path: Option<path::Key>,
        sent: S,
    ) -> Result<(), Error> {
        let spill = self
            .values
            .try_spill::<MAX>(1)
            .map_err(|reason| Error::Capacity { data, reason })?;
        let (key, after) = probe::Key::issue(*next, data)?;
        self.values
            .append(spill, &[probe::Entry::new(key, data, path, sent)]);
        *next = after;
        Ok(())
    }
}

impl<const MAX: usize> Split<probe::Retirement, MAX> {
    pub(super) fn acknowledge(&mut self, sequence: VarInt) {
        if let Some(index) = self.ready().iter().position(|row| row.sequence == sequence) {
            self.values.remove::<true>(index);
        }
    }
}

impl<const MAX: usize> Split<probe::Entry<owner::Key<kind::Challenge>, probe::Sent>, MAX> {
    pub(in crate::conn::output::control) fn validate(
        &mut self,
        set: &mut Set,
        token: [u8; 8],
    ) -> Completion {
        for (index, row) in self.ready().iter().enumerate() {
            if row.data == token && !matches!(row.sent, probe::Sent::Pending) {
                let accepted = Completion::Accepted {
                    path: row.path,
                    expanded: matches!(row.sent, probe::Sent::Expanded),
                };
                let mut control = row.control;
                self.values.remove::<true>(index);
                set.remove(&mut control);
                return accepted;
            }
        }
        Completion::Unmatched
    }

    pub(in crate::conn::output::control) fn cancel<const TRACKED: usize>(
        &mut self,
        set: &mut Set,
        data: [u8; 8],
        effects: &mut conn::Effects<TRACKED>,
    ) {
        for (index, row) in self.iter().enumerate() {
            if row.data == data {
                if row.path.is_none() {
                    let mut control = row.control;
                    self.values.remove::<false>(index);
                    set.remove(&mut control);
                    effects.insert(conn::Effects::SCHEDULER);
                }
                return;
            }
        }
    }

    pub(in crate::conn::output::control) fn abandon(&mut self, set: &mut Set, path: path::Key) {
        let mut end = self.len();
        while end != 0 {
            let prefix = &self[..end];
            let Some((index, row)) = prefix
                .iter()
                .enumerate()
                .rfind(|entry| entry.1.path == Some(path))
            else {
                break;
            };
            let mut control = row.control;
            self.values.remove::<false>(index);
            set.remove(&mut control);
            end = index;
        }
    }
}

pub(in crate::conn::output::control) fn challenge(
    state: &mut probe::State,
    index: probe::Position,
    bytes: usize,
) {
    let sent = &mut state.challenges.values.parts_mut().1[usize::from(index.0)].sent;
    *sent = if bytes < pmtud::BASE_PMTU as usize || matches!(sent, probe::Sent::Short) {
        probe::Sent::Short
    } else {
        probe::Sent::Expanded
    };
}

pub(in crate::conn::output::control) fn response(
    state: &mut probe::State,
    index: probe::Position,
) -> Option<probe::Relocated> {
    let last = state
        .response_controls
        .values
        .remove::<true>(usize::from(index.0));
    (last != usize::from(index.0)).then_some(probe::Relocated {
        from: probe::Position(last as u8),
        to: index,
    })
}

const _: () = assert!(conn::MAX_PATH_TOKENS <= u8::MAX as usize);
const _: () = assert!(std::mem::size_of::<Split<u64, 64>>() == 4 * std::mem::size_of::<usize>());
