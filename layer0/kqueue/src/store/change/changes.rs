use std::marker;

use dope_sys::table::change::{self, Filter, Id as _};
use o3::{alloc, depot::index::set, mem::quota};

use crate::store::change::{
    Delete, Id, Interest, Tail,
    sealed::{self, rows::Rows},
};

pub struct Changes<S: change::raw::Slots> {
    pub(super) rows: Rows,
    pub(super) staged: Vec<libc::kevent>,
    pub(super) first_delete: usize,
    slots: marker::PhantomData<S::Capacity>,
}

impl<S: change::raw::Slots> change::Changes for Changes<S> {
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
        const { assert!(S::MAX <= libc::c_int::MAX as usize / 2) };
        let events = S::count(capacity) * 2;
        Ok(Self {
            rows: Rows::try_new(events as u32)?,
            staged: alloc::VecExt::try_new(events)?,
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
        entries: impl Iterator<Item = Result<Option<(Self::Id, Filter)>, change::Index<S::Index>>>,
    ) -> Result<Self::Deletion<'_>, change::Index<S::Index>> {
        self.rows.clear_plan();
        for entry in entries {
            let Some((id, filter)) = entry? else { continue };
            let index = id.slot().into();
            let row = self
                .rows
                .entry(S::offset(index), filter)
                .ok_or_else(|| change::Index::new(index, filter))?;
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

    fn batch<Tag>(&mut self, budget: &mut quota::Lease<'_, Tag>) -> Self::Tail<'_> {
        let granted = self.rows.events(budget.remaining()).map_while(|update| {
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

impl<S: change::raw::Slots> Changes<S> {
    pub(crate) fn interest<const FILTER: i16>(
        &mut self,
        id: Id<S::Physical>,
        filter: Filter,
    ) -> Option<Interest<'_, S, FILTER>> {
        Some(Interest {
            id,
            entry: self.rows.entry(S::offset(id.slot().into()), filter)?,
        })
    }

    pub(crate) fn discard(&mut self, offset: usize) {
        self.rows.discard(offset);
    }
}
