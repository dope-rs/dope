pub(in crate::conn) mod changes;
pub(in crate::conn::output) mod raw;

use crate::conn::{
    life::options::capacity,
    machine::storage::compact,
    output::{control, delivery},
};
use control::{journal::Error, owner, revision};
use o3::depot::{
    self,
    arena::slab::key::{Generation, Handle, Parts},
    capacity::Count,
    index::Initialized,
    queue::links,
};
use std::num::NonZero;

#[derive(Clone, Copy)]
pub(in crate::conn::output::control) enum Status {
    Queued,
    InFlight {
        carriers: NonZero<u16>,
        probe_round: u32,
    },
}

pub(in crate::conn::output::control) struct Slot {
    pub(in crate::conn::output::control) revision: Generation<{ revision::MAX }>,
    pub(in crate::conn::output::control) record: delivery::Control,
    pub(in crate::conn::output::control) status: Status,
    pub(in crate::conn::output::control) hook: links::Hook,
}

impl From<(links::Index, delivery::Control)> for Slot {
    fn from((index, record): (links::Index, delivery::Control)) -> Self {
        Self {
            revision: Generation::MIN,
            record,
            status: Status::Queued,
            hook: links::Hook::new(index),
        }
    }
}

pub(in crate::conn::output::control) struct Flight {
    pub(in crate::conn::output::control) chain: links::raw::Chain,
    pub(in crate::conn::output::control) cursor: Option<links::Index>,
    pub(in crate::conn::output::control) round: u32,
}

pub(in crate::conn) struct Set {
    slots: compact::raw::Core<Slot, Generation<{ owner::MAX }>>,
    limit: Count,
    pub(in crate::conn::output::control) bits: u16,
    pub(in crate::conn::output::control) ready_bits: u16,
    kind_counts: [u16; control::LANE_COUNT],
    pub(in crate::conn::output::control) ready: [links::raw::Chain; control::LANE_COUNT],
    pub(in crate::conn::output::control) flight: Flight,
}

impl Set {
    pub(in crate::conn::output::control) fn new(
        limit: capacity::Capacity<capacity::Control>,
    ) -> Self {
        let limit = Count::new(limit.as_u32());
        Self {
            slots: compact::raw::Core::empty(limit),
            limit,
            bits: 0,
            ready_bits: 0,
            kind_counts: [0; control::LANE_COUNT],
            ready: [const { links::raw::Chain::new() }; control::LANE_COUNT],
            flight: Flight {
                chain: links::raw::Chain::new(),
                cursor: None,
                round: 0,
            },
        }
    }

    pub(in crate::conn) fn available(&self) -> Count {
        self.slots.available()
    }

    pub(in crate::conn) fn bytes(&self) -> usize {
        self.slots.capacity().get()
            * compact::raw::Core::<Slot, Generation<{ owner::MAX }>>::SLOT_SIZE
    }

    pub(in crate::conn::output::control) fn entry<Kind>(
        &self,
        owner: Option<owner::Key<Kind>>,
    ) -> Option<&Slot> {
        let parts = owner?.inner();
        self.slots.get(parts.index(), parts.generation())
    }

    pub(in crate::conn::output::control) fn try_reserve(
        &mut self,
        records: Count,
    ) -> Result<(), control::Admission> {
        // SAFETY: limit is this unchanged Core's original logical capacity.
        let spare = unsafe { self.slots.try_grow(records, self.limit) }
            .map_err(|reason| control::Admission { records, reason })?;
        if let Some(spare) = spare {
            // SAFETY: the growth preserves this same initialized prefix.
            unsafe { self.slots.replace(spare) };
        }
        Ok(())
    }

    pub(in crate::conn) fn try_insert<Kind>(
        &mut self,
        record: delivery::Control,
    ) -> Result<owner::Key<Kind>, control::Admission> {
        self.try_reserve(Count::new(1))?;
        // SAFETY: this root just admitted one vacancy for this record.
        Ok(unsafe { raw::insert(self, record) })
    }

    pub(in crate::conn) fn remove<Kind>(&mut self, owner: &mut Option<owner::Key<Kind>>) {
        let Some(owner) = owner.take() else {
            return;
        };
        let parts = owner.inner();
        let Some(slot) = self.slots.get(parts.index(), parts.generation()) else {
            return;
        };
        let lane = control::kind(slot.record);
        let status = slot.status;
        let index = unsafe { depot::raw::Word::from_offset(parts.index() as usize) };
        // SAFETY: the same generation lookup admits this retained row.
        unsafe { raw::remove_at(self, index, lane, status) };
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
        let Some(slot) = self.slots.get(parts.index(), parts.generation()) else {
            *owner = None;
            return Err(Error::Vacant);
        };
        if slot.record == record {
            return Ok(());
        }
        let index = unsafe { depot::raw::Word::from_offset(parts.index() as usize) };
        let Some(next) = slot.revision.checked_add(1) else {
            let spent = revision::Key::new(parts, slot.revision);
            let lane = control::kind(slot.record);
            let status = slot.status;
            unsafe { raw::remove_at(self, index, lane, status) };
            *owner = None;
            return Err(Error::Revision(spent));
        };
        // SAFETY: the original owner lookup retains this row and next revision.
        unsafe { raw::replace_at(self, index, next, record) };
        Ok(())
    }

    pub(in crate::conn) fn try_queue<Kind>(
        &mut self,
        owner: &mut Option<owner::Key<Kind>>,
        record: delivery::Control,
    ) -> Result<(), control::Admission> {
        let Some(action) = changes::Action::classify(self, *owner, record) else {
            return Ok(());
        };
        self.try_reserve(Count::new(action.admission()))?;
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
        let flight = &mut self.flight;
        let cycle = flight.round;
        let next = if let Some(next) = cycle.checked_add(1) {
            next
        } else {
            for index in 0..self.slots.state().initialized().raw() {
                let Some((epoch, _)) = self.slots.entry_at(index) else {
                    continue;
                };
                let key =
                    Handle::<control::Tag, { owner::MAX }>::from_parts(Parts::new(index, epoch));
                let mut live =
                    unsafe { depot::raw::Proof::<_, Initialized<()>>::new((&mut self.slots, key)) };
                if let Status::InFlight {
                    probe_round: round, ..
                } = &mut compact::raw::write(&mut live).status
                {
                    *round = 0;
                }
            }
            1
        };
        flight.round = next;
        flight.cursor = flight.chain.first();
    }
}
