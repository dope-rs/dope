use std::{cell::Cell, iter};

use crate::table::change;
use dope_sys::table::change::Filter;
use o3::{
    alloc,
    depot::{capacity, index::set},
};

use crate::store::change::{
    Entry,
    entry::{Record, Update},
};

pub(in crate::store::change) struct Rows {
    pairs: set::Pairs<Record, 2>,
    count: Cell<usize>,
}

impl Rows {
    pub(in crate::store::change) fn try_new(pairs: capacity::Count) -> Result<Self, alloc::Error> {
        Ok(Self {
            pairs: set::Pairs::try_new(pairs)?,
            count: Cell::new(0),
        })
    }

    pub(in crate::store::change) fn len(&self) -> usize {
        self.count.get()
    }

    pub(in crate::store::change) fn entry(
        &self,
        offset: usize,
        filter: Filter,
    ) -> Option<Entry<'_>> {
        let pair = self.pairs.rev_pair(offset)?;
        Some(self.project(pair.entry(filter == Filter::Read)))
    }

    pub(in crate::store::change) fn discard(&self, offset: usize) {
        if let Some(pair) = self.pairs.rev_pair(offset) {
            for second in [false, true] {
                self.project(pair.entry(second)).set(None);
            }
        }
    }

    fn project<'a>(
        &'a self,
        (record, pending): (
            &'a Record,
            set::Entry<&'a set::State<(), usize, 2>, (), usize, 2>,
        ),
    ) -> Entry<'a> {
        Entry {
            record,
            pending,
            count: &self.count,
        }
    }

    pub(in crate::store::change) fn events(
        &self,
        limit: usize,
    ) -> impl Iterator<Item = Update> + '_ {
        let mut next = 0;
        iter::from_fn(move || {
            let (record, row) = self.pairs.find(set::Id::at::<0>(), next)?;
            next = row.index().raw() + 1;
            record.value.get()
        })
        .take(limit.min(self.len()))
    }

    fn drain<const PLANE: usize>(&self) -> impl Iterator<Item = Entry<'_>> {
        let mut next = 0;
        iter::from_fn(move || {
            let pair = self.pairs.take_from(set::Id::at::<PLANE>(), next)?;
            next = pair.1.index().raw() + 1;
            Some(self.project(pair))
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
