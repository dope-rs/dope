use std::marker;

use crate::table::change::{self, Id as _};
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
    pub(super) first_delete: usize,
    slots: marker::PhantomData<S::Capacity>,
}

impl<S: change::Slots> change::Changes for Changes<S> {
    type Slots = S;
    type Id = Id<S::Physical>;
    type Read<'a>
        = Interest<'a, S, { libc::EVFILT_READ }>
    where
        Self: 'a;
    type Write<'a>
        = Interest<'a, S, { libc::EVFILT_WRITE }>
    where
        Self: 'a;
    type Tail<'a>
        = Tail<'a, S>
    where
        Self: 'a;
    type Deletion<'a>
        = Delete<'a>
    where
        Self: 'a;

    fn try_new(capacity: S::Capacity) -> Result<Self, alloc::Error> {
        const { assert!(<S::Capacity as depot::raw::Compact>::MAX <= libc::c_int::MAX as u32 / 2) };
        let pairs = capacity::Count::new(depot::raw::Compact::into_raw(capacity));
        Ok(Self {
            rows: Rows::try_new(pairs)?,
            staged: alloc::Global.try_vec(pairs.get() * 2)?,
            first_delete: usize::MAX,
            slots: marker::PhantomData,
        })
    }

    fn read(&mut self, id: Self::Id) -> Option<Self::Read<'_>> {
        self.interest(id, Filter::Read)
    }

    fn write(&mut self, id: Self::Id) -> Option<Self::Write<'_>> {
        self.interest(id, Filter::Write)
    }

    fn try_delete(
        &mut self,
        entries: impl Iterator<Item = Result<Option<(Self::Id, Filter)>, Index<S::Index>>>,
    ) -> Result<Self::Deletion<'_>, Index<S::Index>> {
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

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn len(&self) -> usize {
        self.rows.len()
    }

    fn batch<Tag>(&mut self, budget: &mut Lease<quota::Return<'_, Tag, usize>>) -> Self::Tail<'_> {
        let granted = self.rows.events(*budget.item()).map_while(|update| {
            budget.take()?.commit();
            Some(update)
        });
        self.first_delete = sealed::stage(&mut self.staged, granted);
        Tail(self)
    }

    fn tail(&mut self, limit: usize) -> Self::Tail<'_> {
        self.first_delete = sealed::stage(&mut self.staged, self.rows.events(limit));
        Tail(self)
    }
}

impl<S: change::Slots> Changes<S> {
    pub(crate) fn interest<const FILTER: i16>(
        &mut self,
        id: Id<S::Physical>,
        filter: Filter,
    ) -> Option<Interest<'_, S, FILTER>> {
        Some(Interest {
            id,
            entry: self.rows.entry(
                <S::Index as depot::raw::Compact>::into_raw(id.slot().into()) as usize,
                filter,
            )?,
        })
    }

    pub(crate) fn discard(&mut self, offset: usize) {
        self.rows.discard(offset);
    }
}
