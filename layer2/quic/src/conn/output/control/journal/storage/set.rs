use crate::conn::{
    self,
    life::options::capacity,
    output::{control, delivery},
};
use control::{
    journal::{
        Error,
        storage::{self, FLIGHT, Slot, Status, Table, lanes::Lanes},
    },
    owner, probe, revision,
};
use o3::depot::capacity::Count;

pub(in crate::conn) struct Set {
    pub(super) slots: Table,
    pub(super) lanes: Lanes,
    pub(in crate::conn::output::control) round: u32,
    limit: capacity::Capacity<capacity::Control>,
}

impl Set {
    pub(in crate::conn::output::control) fn new(
        limit: capacity::Capacity<capacity::Control>,
    ) -> Self {
        Self {
            slots: Table::empty(),
            lanes: Lanes::new(),
            round: 0,
            limit,
        }
    }

    pub(in crate::conn) fn available(&self) -> Count {
        Count::new(self.limit.as_u32() - self.slots.capacity().raw() + self.slots.available().raw())
    }

    pub(in crate::conn) fn bytes(&self) -> usize {
        self.slots.capacity().get() * Table::SLOT_SIZE
    }

    pub(in crate::conn::output::control) fn entry<Kind>(
        &self,
        owner: Option<owner::Key<Kind>>,
    ) -> Option<&Slot> {
        Some(self.slots.get(storage::key(owner?.inner()))?.get())
    }

    pub(super) fn try_reserve(&mut self, records: Count) -> Result<(), control::Admission> {
        if let Some(growth) = self
            .slots
            .try_grow(records, self.limit.get(), conn::BATCH_FLOOR)
            .map_err(|reason| control::Admission { records, reason })?
        {
            growth.commit();
        }
        Ok(())
    }

    pub(in crate::conn) fn try_insert<Kind>(
        &mut self,
        record: delivery::Control,
    ) -> Result<owner::Key<Kind>, control::Admission> {
        self.try_reserve(Count::new(1))?;
        Ok(storage::insert(self, record))
    }

    pub(in crate::conn::output::control) fn publish<T: probe::Pending>(
        &mut self,
        mut pending: &mut [T],
        ready: &mut Count,
    ) -> Result<(), control::Admission> {
        while !pending.is_empty() {
            self.try_reserve(Count::new(1))?;
            let count = self.slots.available().get().min(pending.len());
            let (rows, rest) = pending.split_at_mut(count);
            for row in rows {
                let (record, owner) = row.record();
                *owner = Some(storage::insert(self, record));
            }
            *ready = Count::new(ready.raw() + count as u32);
            pending = rest;
        }
        Ok(())
    }

    pub(in crate::conn) fn remove<Kind>(&mut self, owner: &mut Option<owner::Key<Kind>>) {
        if let Some(owner) = owner.take()
            && let Ok(row) = self.slots.occupied(storage::key(owner.inner()))
        {
            self.lanes.remove(row);
        }
    }

    pub(in crate::conn) fn revise<Kind>(
        &mut self,
        owner: &mut Option<owner::Key<Kind>>,
        record: delivery::Control,
    ) -> Result<(), Error> {
        let Some(key) = *owner else {
            return Err(Error::Vacant);
        };
        let parts = key.inner();
        let Ok(row) = self.slots.occupied(storage::key(parts)) else {
            *owner = None;
            return Err(Error::Vacant);
        };
        let view = row.view();
        let slot = view.get();
        if slot.record == record {
            return Ok(());
        }
        let Some(next) = slot.revision.checked_add(1) else {
            let spent = revision::Key::new(parts, slot.revision);
            self.lanes.remove(row);
            *owner = None;
            return Err(Error::Revision(spent));
        };
        self.lanes.replace(row, next, record);
        Ok(())
    }

    pub(in crate::conn) fn try_queue<Kind>(
        &mut self,
        owner: &mut Option<owner::Key<Kind>>,
        record: delivery::Control,
    ) -> Result<(), control::Admission> {
        if let Some(key) = *owner
            && let Ok(row) = self.slots.occupied(storage::key(key.inner()))
        {
            let view = row.view();
            let slot = view.get();
            if slot.record == record {
                return Ok(());
            }
            if let Some(next) = slot.revision.checked_add(1) {
                self.lanes.replace(row, next, record);
                return Ok(());
            }
            if key.inner().generation().get() == owner::MAX {
                self.try_reserve(Count::new(1))?;
                self.remove(owner);
            } else {
                self.lanes.remove(row);
            }
        } else {
            self.try_reserve(Count::new(1))?;
        }
        *owner = Some(storage::insert(self, record));
        Ok(())
    }

    pub(in crate::conn) fn clear(&mut self, signal: &mut owner::Signal) {
        let mut owner = signal.owner();
        self.remove(&mut owner);
        signal.clear();
    }

    pub(in crate::conn) fn is_queued<K>(&self, owner: Option<owner::Key<K>>) -> bool {
        self.entry(owner)
            .is_some_and(|entry| matches!(entry.status, Status::Queued))
    }

    pub(in crate::conn) fn is_empty(&self) -> bool {
        self.lanes.bits == 0
    }

    pub(in crate::conn) fn has_sendable(&self) -> bool {
        self.lanes.ready & (control::PREFIX | control::SUFFIX) != 0
    }

    pub(in crate::conn) fn can_queue<K>(&self, key: Option<owner::Key<K>>) -> bool {
        match key {
            None => self.available().raw() != 0,
            Some(owner) => self.is_queued(Some(owner)),
        }
    }

    pub(in crate::conn) fn arm(&mut self) {
        self.slots.arm((), FLIGHT);
        if let Some(next) = self.round.checked_add(1) {
            self.round = next;
            return;
        }
        while let Some(mut row) = self.slots.probe_mut(()) {
            row.advance();
            if let Status::InFlight {
                probe_round: round, ..
            } = &mut row.get_mut().status
            {
                *round = 0;
            }
        }
        self.slots.arm((), FLIGHT);
        self.round = 1;
    }
}

const _: () = assert!(
    size_of::<Set>()
        == size_of::<Table>() + (control::LANE_COUNT + 3) * size_of::<u16>() + size_of::<u32>()
);
