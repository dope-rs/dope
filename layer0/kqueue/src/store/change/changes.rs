use std::marker;

use crate::table::change;
use dope_sys::table::change::{Filter, Index};
use o3::{
    alloc,
    depot::{self, capacity, index::set},
    mem::{Lease, quota},
};

use crate::store::change::{
    Delete, Id, Interest, Tail,
    sealed::{self, rows::Rows},
};

pub struct Changes<S: change::Slots> {
    pub(super) rows: Rows,
    pub(super) staged: Vec<libc::kevent>,
    pub(super) deletes: usize,
    slots: marker::PhantomData<S::Capacity>,
}

impl<S: change::Slots> Changes<S> {
    pub(crate) fn try_new(capacity: S::Capacity) -> Result<Self, alloc::Error> {
        const { assert!(<S::Capacity as depot::raw::Compact>::MAX <= libc::c_int::MAX as u32 / 2) };
        let pairs = capacity::Count::new(depot::raw::Compact::into_raw(capacity));
        Ok(Self {
            rows: Rows::try_new(pairs)?,
            staged: alloc::Global.try_vec(pairs.get() * 2)?,
            deletes: 0,
            slots: marker::PhantomData,
        })
    }

    pub fn try_delete(
        &mut self,
        entries: impl Iterator<Item = Result<Option<(Id<S::Physical>, Filter)>, Index<S::Index>>>,
    ) -> Result<Delete<'_>, Index<S::Index>> {
        self.rows.clear_plan();
        for entry in entries {
            let Some((id, filter)) = entry? else { continue };
            let index = id.slot().into();
            let row = self
                .rows
                .entry(depot::raw::Compact::into_raw(index) as usize, filter)
                .ok_or_else(|| Index::new(index, filter))?;
            row.record.planned.set(id.fd());
            row.pending.set(set::Id::at::<1>());
        }
        Ok(Delete(&mut self.rows))
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub(crate) fn batch<Tag>(
        &mut self,
        budget: &mut Lease<quota::Return<'_, Tag, usize>>,
    ) -> Tail<'_, S, true> {
        let granted = self.rows.events(*budget.item()).map_while(|update| {
            budget.take()?.commit();
            Some(update)
        });
        self.deletes = sealed::stage::<true>(&mut self.staged, granted);
        Tail(self)
    }

    pub fn tail(&mut self, limit: usize) -> Tail<'_, S> {
        sealed::stage::<false>(&mut self.staged, self.rows.events(limit));
        Tail(self)
    }

    pub fn interest<const FILTER: i16>(
        &mut self,
        id: Id<S::Physical>,
    ) -> Option<Interest<'_, S, FILTER>> {
        Some(Interest {
            id,
            entry: self.rows.entry(
                <S::Index as depot::raw::Compact>::into_raw(id.slot().into()) as usize,
                Interest::<S, FILTER>::KIND,
            )?,
        })
    }

    pub(crate) fn discard(&mut self, offset: usize) {
        self.rows.discard(offset);
    }
}
