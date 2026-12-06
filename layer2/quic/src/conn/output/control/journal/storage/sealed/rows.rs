use crate::conn::{life::options::capacity, output::control};
use control::{
    journal::storage::{Slot, sealed::Table},
    owner,
};
use o3::depot::{self, arena::slab::key::Parts, capacity::Count, queue::links};

pub(in crate::conn::output::control::journal::storage) struct Rows {
    pub(in crate::conn::output::control::journal::storage) slots: Table,
    limit: capacity::Capacity<capacity::Control>,
    counts: [u16; control::LANE_COUNT],
}

impl Rows {
    pub(super) fn new(limit: capacity::Capacity<capacity::Control>) -> Self {
        Self {
            slots: Table::empty(Count::new(limit.as_u32())),
            limit,
            counts: [0; control::LANE_COUNT],
        }
    }

    pub(super) fn room(&self) -> usize {
        let used = self.limit.as_u32() - self.slots.available().raw();
        (self.slots.capacity().raw() - used) as usize
    }

    pub(in crate::conn::output::control::journal::storage) fn locate(
        &self,
        parts: Parts<{ owner::MAX }>,
    ) -> Option<(links::Index, &Slot)> {
        let slot = self.slots.get(parts.index(), parts.generation())?;
        let index = unsafe { depot::raw::Word::from_offset(parts.index() as usize) };
        Some((index, slot))
    }

    pub(super) fn try_reserve(&mut self, records: Count) -> Result<(), control::Admission> {
        // SAFETY: limit is this unchanged Core's original logical capacity.
        let spare = unsafe {
            self.slots
                .try_grow(records, Count::new(self.limit.as_u32()))
        }
        .map_err(|reason| control::Admission { records, reason })?;
        if let Some(spare) = spare {
            // SAFETY: the growth preserves this same initialized prefix.
            unsafe { self.slots.replace(spare) };
        }
        Ok(())
    }

    pub(in crate::conn::output::control::journal::storage) fn change(
        &mut self,
        bits: &mut u16,
        old: Option<control::Lane>,
        new: Option<control::Lane>,
    ) {
        if old == new {
            return;
        }
        if let Some(lane) = old {
            let count = lane.bind_mut(&mut self.counts);
            *count -= 1;
            if *count == 0 {
                *bits &= !lane.bit();
            }
        }
        if let Some(lane) = new {
            *lane.bind_mut(&mut self.counts) += 1;
            *bits |= lane.bit();
        }
    }
}
const _: () =
    assert!(size_of::<Rows>() == size_of::<Table>() + (control::LANE_COUNT + 1) * size_of::<u16>());
