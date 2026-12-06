use crate::conn::{
    life::options::capacity,
    output::{control, delivery},
};
use control::journal::storage::sealed::{Table, rows};
use control::journal::{
    Error,
    storage::{self, Flight, Slot, Status, sealed::Action},
};
use control::{owner, probe, revision};
use o3::depot::{capacity::Count, queue::links};

pub(in crate::conn) struct Set {
    pub(in crate::conn::output::control::journal::storage) rows: rows::Rows,
    pub(in crate::conn::output::control) bits: u16,
    pub(in crate::conn::output::control) ready_bits: u16,
    pub(in crate::conn::output::control) ready: [links::raw::Chain; control::LANE_COUNT],
    pub(in crate::conn::output::control) flight: Flight,
}

impl Set {
    pub(in crate::conn::output::control) fn new(
        limit: capacity::Capacity<capacity::Control>,
    ) -> Self {
        Self {
            rows: rows::Rows::new(limit),
            bits: 0,
            ready_bits: 0,
            ready: [const { links::raw::Chain::new() }; control::LANE_COUNT],
            flight: Flight {
                chain: links::raw::Chain::new(),
                cursor: None,
                round: 0,
            },
        }
    }

    pub(in crate::conn) fn available(&self) -> Count {
        self.rows.slots.available()
    }

    pub(in crate::conn) fn bytes(&self) -> usize {
        self.rows.slots.capacity().get() * Table::SLOT_SIZE
    }

    pub(in crate::conn::output::control) fn entry<Kind>(
        &self,
        owner: Option<owner::Key<Kind>>,
    ) -> Option<&Slot> {
        self.rows.locate(owner?.inner()).map(|entry| entry.1)
    }

    pub(in crate::conn) fn try_insert<Kind>(
        &mut self,
        record: delivery::Control,
    ) -> Result<owner::Key<Kind>, control::Admission> {
        self.rows.try_reserve(Count::new(1))?;
        // SAFETY: this root just admitted one vacancy for this record.
        Ok(unsafe { storage::raw::insert(self, record) })
    }

    pub(in crate::conn::output::control) fn publish<T: probe::Pending>(
        &mut self,
        mut pending: &mut [T],
        ready: &mut Count,
    ) -> Result<(), control::Admission> {
        while !pending.is_empty() {
            self.rows.try_reserve(Count::new(1))?;
            let count = self.rows.room().min(pending.len());
            let (rows, rest) = pending.split_at_mut(count);
            for row in rows {
                let (record, owner) = row.record();
                *owner = Some(unsafe { storage::raw::insert(self, record) });
            }
            *ready = Count::new(ready.raw() + count as u32);
            pending = rest;
        }
        Ok(())
    }

    pub(in crate::conn) fn remove<Kind>(&mut self, owner: &mut Option<owner::Key<Kind>>) {
        let Some(owner) = owner.take() else {
            return;
        };
        let Some((index, slot)) = self.rows.locate(owner.inner()) else {
            return;
        };
        let lane = control::kind(slot.record);
        let status = slot.status;
        unsafe { storage::raw::remove_at(self, index, lane, status) };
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
        let Some((index, slot)) = self.rows.locate(parts) else {
            *owner = None;
            return Err(Error::Vacant);
        };
        if slot.record == record {
            return Ok(());
        }
        let old = (control::kind(slot.record), slot.status);
        let Some(next) = slot.revision.checked_add(1) else {
            let spent = revision::Key::new(parts, slot.revision);
            unsafe { storage::raw::remove_at(self, index, old.0, old.1) };
            *owner = None;
            return Err(Error::Revision(spent));
        };
        // SAFETY: the original owner lookup retains this row and next revision.
        unsafe { storage::raw::replace_at(self, index, old, next, record) };
        Ok(())
    }

    pub(in crate::conn) fn try_queue<Kind>(
        &mut self,
        owner: &mut Option<owner::Key<Kind>>,
        record: delivery::Control,
    ) -> Result<(), control::Admission> {
        let Some(action) = Action::classify(self, *owner, record) else {
            return Ok(());
        };
        if action.admission() != 0 {
            self.rows.try_reserve(Count::new(1))?;
        }
        action.commit(self, record, owner);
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
        self.bits == 0
    }

    pub(in crate::conn) fn has_sendable(&self) -> bool {
        self.ready_bits & (control::PREFIX | control::SUFFIX) != 0
    }

    pub(in crate::conn) fn can_queue<K>(&self, key: Option<owner::Key<K>>) -> bool {
        match key {
            None => self.available().raw() != 0,
            Some(owner) => self.is_queued(Some(owner)),
        }
    }

    pub(in crate::conn) fn arm(&mut self) {
        let first = self.flight.chain.first();
        let cycle = self.flight.round;
        let next = if let Some(next) = cycle.checked_add(1) {
            next
        } else {
            let mut next = first;
            while let Some(index) = next {
                // SAFETY: only occupied in-flight rows are linked in this chain.
                let mut live = unsafe { storage::raw::occupied(self, index) };
                let slot = live.value_mut();
                next = slot.hook.next_index();
                if let Status::InFlight {
                    probe_round: round, ..
                } = &mut slot.status
                {
                    *round = 0;
                }
            }
            1
        };
        self.flight.round = next;
        self.flight.cursor = first;
    }
}
