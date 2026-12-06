use std::{cell::Cell, iter};

use dope_sys::table::change::{self, Filter};
use o3::{
    alloc, depot,
    depot::{
        capacity,
        index::{self, bitmap, set},
    },
};

use crate::store::change::{
    Entry,
    entry::{Record, Update},
};

pub(in crate::store::change) struct Rows {
    records: Box<[Record]>,
    members: set::State<(), usize, 2>,
    count: Cell<usize>,
}

impl Rows {
    pub(in crate::store::change) fn try_new(events: u32) -> Result<Self, alloc::Error> {
        Ok(Self {
            records: alloc::BoxSliceExt::try_default(events as usize)?,
            members: set::State::try_new(
                capacity::Count::new(events).into(),
                [bitmap::Fill::Empty; 2],
            )?,
            count: Cell::new(0),
        })
    }

    pub(in crate::store::change) fn len(&self) -> usize {
        self.count.get()
    }

    fn first(&self, offset: usize) -> Option<usize> {
        let slots = self.records.len() / 2;
        if offset >= slots {
            return None;
        }
        Some((slots - 1 - offset) * 2)
    }

    pub(in crate::store::change) fn entry(
        &self,
        offset: usize,
        filter: Filter,
    ) -> Option<Entry<'_>> {
        let ordinal = self.first(offset)? + usize::from(filter == Filter::Read);
        // SAFETY: first admitted the pair; both filter ordinals are in this same set.
        Some(unsafe { self.at(ordinal) })
    }

    pub(in crate::store::change) fn discard(&self, offset: usize) {
        if let Some(first) = self.first(offset) {
            for ordinal in first..first + 2 {
                // SAFETY: first admitted both ordinals of this slot.
                unsafe { self.at(ordinal) }.set(None);
            }
        }
    }

    unsafe fn at(&self, ordinal: usize) -> Entry<'_> {
        // SAFETY: the caller supplies an admitted ordinal in the fixed records/set domain.
        let position =
            unsafe { depot::raw::Proof::new((&self.members, index::Ordinal::new(ordinal))) };
        self.project(position.into())
    }

    fn project<'a>(
        &'a self,
        row: set::Entry<&'a set::State<(), usize, 2>, (), usize, 2>,
    ) -> Entry<'a> {
        // SAFETY: each caller selects this row from self.members. Both allocations
        // have the same immutable extent and the records use bitmap ordinal order.
        let record = unsafe { self.records.get_unchecked(row.index().raw()) };
        Entry {
            record,
            pending: row,
            count: &self.count,
        }
    }

    pub(in crate::store::change) fn events(
        &self,
        limit: usize,
    ) -> impl Iterator<Item = Update> + '_ {
        let mut next = 0;
        iter::from_fn(move || {
            let row = self.members.get::<0>().find(index::Ordinal::new(next))?;
            next = row.index().raw() + 1;
            self.project(row).get()
        })
        .take(limit.min(self.len()))
    }

    fn drain<const PLANE: usize>(&self) -> impl Iterator<Item = Entry<'_>> {
        let mut next = 0;
        iter::from_fn(move || {
            let row = self
                .members
                .get::<PLANE>()
                .pop_from(index::Ordinal::new(next))?;
            next = row.index().raw() + 1;
            Some(self.project(row.into_entry()))
        })
    }

    pub(in crate::store::change) fn remove(&self, count: usize) {
        let mut removed = 0;
        for entry in self.drain::<0>().take(count.min(self.len())) {
            entry.record.value.set(None);
            removed += 1;
        }
        self.count.set(self.len() - removed);
    }

    pub(in crate::store::change) fn clear_plan(&self) {
        self.drain::<1>().for_each(drop);
    }
}

pub struct Delete<'a>(pub(in crate::store::change) &'a mut Rows);

impl change::Delete for Delete<'_> {
    fn commit(self) {
        let rows = self.0;
        rows.remove(rows.len());
        let mut count = 0;
        for entry in rows.drain::<1>() {
            let filter = if entry.pending.index().raw() % 2 == 0 {
                Filter::Write
            } else {
                Filter::Read
            };
            entry
                .record
                .value
                .set(Some(Update::delete(entry.record.planned.get(), filter)));
            entry.pending.set(set::Id::at::<0>());
            count += 1;
        }
        rows.count.set(count);
    }
}
