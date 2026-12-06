mod cells;

use crate::conn;
use crate::conn::output::control::{self, journal::storage::Set, kind, owner, probe};
use crate::conn::wire::path;
use crate::conn::wire::path::probe::{Completion, Error};
use crate::proto::recovery::pmtud;
use crate::wire::varint::VarInt;
use cells::Cells;
use o3::depot::capacity;
use std::{num::NonZero, ops, ptr};

/// The initialized records include a prefix already published to the control journal.
pub(in crate::conn::output::control) struct Split<T: Copy, const MAX: usize> {
    values: Cells<T>,
    ready: capacity::Count,
}

impl<T: Copy, const MAX: usize> Split<T, MAX> {
    pub(super) const fn new() -> Self {
        const { assert!(MAX <= u32::MAX as usize) };
        Self {
            values: Cells::new(),
            ready: capacity::Count::EMPTY,
        }
    }

    pub(super) fn try_extend<U: Copy>(&mut self, rows: &[U]) -> Result<(), capacity::Reason>
    where
        T: From<U>,
    {
        let spill = self.values.try_spill::<MAX>(rows.len())?;
        unsafe { self.values.append(spill, rows) };
        Ok(())
    }

    pub(in crate::conn::output::control) fn ready(&self) -> &[T] {
        unsafe { self.values.get_unchecked(..self.ready.get()) }
    }

    pub(super) fn has_pending(&self) -> bool {
        self.ready.get() != self.values.len()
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
        let start = self.ready.get();
        let values = &mut self.values[..];
        let count = (*work).min(values.len() - start);
        let pending = unsafe { values.get_unchecked_mut(start..start + count) };
        set.publish(pending, &mut self.ready)?;
        *work -= count;
        Ok(())
    }

    /// # Safety
    /// This owner supplied the initialized index. READY selects its ready prefix.
    unsafe fn remove<const READY: bool>(&mut self, index: usize) {
        let (len, entries) = self.values.parts_mut();
        let last = len.raw() - 1;
        let entries = entries.as_mut_ptr();
        let hole = if READY || index < self.ready.get() {
            let ready = self.ready.raw() - 1;
            self.ready = capacity::Count::new(ready);
            if index != ready as usize {
                unsafe { ptr::copy(entries.add(ready as usize), entries.add(index), 1) };
            }
            ready as usize
        } else {
            index
        };
        if hole != last as usize {
            unsafe { ptr::copy(entries.add(last as usize), entries.add(hole), 1) };
        }
        *len = capacity::Count::new(last);
    }
}

impl<T: Copy, const MAX: usize> ops::Deref for Split<T, MAX> {
    type Target = [T];
    fn deref(&self) -> &[T] {
        &self.values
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
        unsafe {
            self.values
                .append(spill, &[probe::Entry::new(key, data, path, sent)])
        };
        *next = after;
        Ok(())
    }
}

impl<const MAX: usize> Split<probe::Retirement, MAX> {
    pub(super) fn acknowledge(&mut self, sequence: VarInt) {
        if let Some(index) = self.ready().iter().position(|row| row.sequence == sequence) {
            unsafe { self.remove::<true>(index) };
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
                unsafe { self.remove::<true>(index) };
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
                    unsafe { self.remove::<false>(index) };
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
            let prefix = unsafe { self.values.get_unchecked(..end) };
            let Some((index, row)) = prefix
                .iter()
                .enumerate()
                .rfind(|entry| entry.1.path == Some(path))
            else {
                break;
            };
            let mut control = row.control;
            unsafe { self.remove::<false>(index) };
            set.remove(&mut control);
            end = index;
        }
    }
}

/// # Safety
/// This packet retains the unchanged ready challenge at index.
pub(in crate::conn::output::control) unsafe fn challenge(
    state: &mut probe::State,
    index: probe::Position,
    bytes: usize,
) {
    let entry = unsafe {
        state
            .challenges
            .values
            .get_unchecked_mut(usize::from(index.0))
    };
    let sent = &mut entry.sent;
    *sent = if bytes < pmtud::BASE_PMTU as usize || matches!(sent, probe::Sent::Short) {
        probe::Sent::Short
    } else {
        probe::Sent::Expanded
    };
}

/// # Safety
/// The original ready response index includes all preceding compactions.
pub(in crate::conn::output::control) unsafe fn response(
    state: &mut probe::State,
    index: probe::Position,
) -> Option<probe::Relocated> {
    let last = state.response_controls.ready.get() - 1;
    let moved = (last != usize::from(index.0)).then_some(probe::Relocated {
        from: probe::Position(last as u8),
        to: index,
    });
    unsafe { state.response_controls.remove::<true>(usize::from(index.0)) };
    moved
}

const _: () = assert!(conn::MAX_PATH_TOKENS <= u8::MAX as usize);
const _: () = assert!(std::mem::size_of::<Split<u64, 64>>() == 4 * std::mem::size_of::<usize>());
