use crate::conn::output::control::{
    self,
    journal::storage::Set,
    probe::{self, storage},
};
use crate::conn::wire::path;
use o3::depot::capacity;
pub(crate) use pending::Pending;
pub(crate) use selected::Selected;
use std::{mem, ops};
use storage::growth;

mod pending;
mod raw;
mod selected;

/// An initialized ready prefix followed by pending values, under one owner.
pub(crate) struct Split<T, const MAX: usize> {
    values: storage::Vec<T, MAX>,
    ready: capacity::Count,
}

impl<T, const MAX: usize> Split<T, MAX> {
    pub(crate) const fn new() -> Self {
        Self {
            values: storage::Vec::new(),
            ready: capacity::Count::EMPTY,
        }
    }

    pub(crate) fn try_insert(&mut self) -> Result<storage::Insert<'_, T, MAX>, capacity::Reason> {
        self.values.try_insert()
    }

    pub(crate) fn try_extend<'b, U>(
        &mut self,
        input: &'b [U],
        mut map: impl FnMut(&'b U) -> T,
    ) -> Result<(), capacity::Reason> {
        growth::Growth::try_new(&mut self.values, input.len())?.grow();
        for item in input {
            storage::Vacant {
                values: &mut self.values,
            }
            .push(map(item));
        }
        Ok(())
    }

    pub(crate) fn ready_mut(&mut self) -> &mut [T] {
        unsafe { self.values.get_unchecked_mut(..self.ready.get()) }
    }

    pub(crate) fn ready(&self) -> &[T] {
        // SAFETY: the ready prefix remains initialized under this shared loan.
        unsafe { self.values.get_unchecked(..self.ready.get()) }
    }

    pub(crate) fn first(&mut self) -> Option<Pending<'_, T, MAX>> {
        if self.ready.get() == self.values.len() {
            return None;
        }
        Some(Pending { owner: self })
    }

    pub(crate) fn has_pending(&self) -> bool {
        self.ready.get() != self.values.len()
    }

    pub(crate) fn select(
        &mut self,
        test: impl FnMut(&T) -> bool,
    ) -> Option<Selected<'_, T, MAX, true>> {
        let index = self.ready_mut().iter().position(test)?;
        Some(Selected { owner: self, index })
    }
}

impl<const MAX: usize> Selected<'_, probe::Challenge, MAX, false> {
    fn discard(self, journal: &mut Set) {
        journal.remove(&mut self.take().control);
    }
}

impl control::Pending {
    pub(in crate::conn) fn cancel_probe(&mut self, data: [u8; 8]) -> bool {
        let owner = &mut self.probe.challenges;
        let Some((index, challenge)) = owner.iter().enumerate().find(|(_, item)| item.data == data)
        else {
            return false;
        };
        if challenge.path.is_some() {
            return false;
        }
        Selected { owner, index }.discard(&mut self.storage);
        true
    }

    pub(in crate::conn) fn abandon_path(&mut self, path: path::Key) {
        let owner = &mut self.probe.challenges;
        let mut end = owner.len();
        while end != 0 {
            // Removal only moves entries at or after the selected index.
            let prefix = unsafe { owner.get_unchecked(..end) };
            let Some(index) = prefix.iter().rposition(|item| item.path == Some(path)) else {
                break;
            };
            Selected { owner, index }.discard(&mut self.storage);
            end = index;
        }
    }
}

impl<T, const MAX: usize> ops::Deref for Split<T, MAX> {
    type Target = [T];

    fn deref(&self) -> &[T] {
        &self.values
    }
}

const _: () = {
    assert!(mem::size_of::<Split<u64, 64>>() == 4 * mem::size_of::<usize>());
};
