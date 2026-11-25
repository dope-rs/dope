use o3::depot;
use o3::depot::index::Initialized;
use o3::depot::queue::{indexed::keyed, links};
use std::num::NonZero;

use crate::conn;
use crate::conn::machine::storage::demand;
use crate::conn::output::control::journal::{
    self, Lanes,
    storage::{Entry, Key, Native, Revision, Set, Slot, Status},
};
use crate::conn::output::{control, delivery};
use control::{owner, revision};

pub(super) struct Insert<'a> {
    pub(super) set: &'a mut Set,
    pub(super) record: delivery::Control,
}

// SAFETY: only successful growth constructs Insert, retaining the original set
// and one concrete record. Its context cannot change storage or consume vacancy.
unsafe impl<'a> demand::raw::Owner<{ owner::MAX }> for Insert<'a> {
    type Value = Slot;
    type Tag = control::Tag;
    type Plane = delivery::Control;
    type Output = (&'a mut Set, ());
    type Context = delivery::Control;

    fn parts(
        &mut self,
    ) -> (
        &mut demand::Table<Slot, control::Tag, { owner::MAX }>,
        Self::Context,
    ) {
        (&mut self.set.slots, self.record)
    }

    fn finish(self) -> Self::Output {
        (self.set, ())
    }
}

/// One occupied journal slot and the queues counted by that same storage owner.
#[must_use]
pub(in crate::conn::output::control) struct Occupied<'a, P = ()> {
    pub(super) slot: Native<'a, P>,
    pub(super) queues: &'a mut journal::Queues,
}

fn project<'a, P>(
    live: depot::raw::Proof<(&'a Move<'_, '_, P>, links::Index), Initialized<()>>,
) -> (Key, &'a Entry) {
    let live = unsafe { live.map(|(owner, index)| (owner.slot.as_table().entries(), index)) };
    let (key, slot) = demand::Entries::project(live);
    (Key::new(key), &slot.value)
}

struct Move<'a, 'slot, P> {
    slot: &'a mut Native<'slot, P>,
    source: &'a keyed::Fifo<Key>,
    target: &'a keyed::Fifo<Key>,
}

// SAFETY: only transitions of the fused occupied owner construct this route;
// the original native slot and that same owner's queues remain borrowed together.
unsafe impl<P> depot::raw::KeyOwner for Move<'_, '_, P> {
    type Key = Key;
    type Fifo = keyed::Fifo<Key>;

    fn parts(&self) -> (Key, &keyed::Link<Key>) {
        (Key::new(self.slot.key()), &self.slot.get().value.hook)
    }

    fn fifo(&self) -> &keyed::Fifo<Key> {
        self.source
    }

    fn link(live: depot::raw::Proof<(&Self, links::Index), Initialized<()>>) -> &keyed::Link<Key> {
        &project(live).1.hook
    }
}

// SAFETY: routing consumes the same detached slot and its two original queues.
unsafe impl<P> depot::raw::KeyRoute for Move<'_, '_, P> {
    type Target = Self;

    unsafe fn route(self) -> Self {
        Self {
            slot: self.slot,
            source: self.target,
            target: self.source,
        }
    }
}

impl<'a> Insert<'a> {
    pub(super) fn commit(self) -> Occupied<'a, delivery::Control> {
        let live = demand::raw::Owner::insert(self);
        let (mut occupied, ()) = Set::project(live);
        let lane = control::kind(occupied.entry().record);
        occupied.move_ready(None, lane);
        change(&mut occupied.queues.lanes, None, lane);
        occupied
    }
}

impl<'a, P> Occupied<'a, P> {
    pub(in crate::conn::output::control) fn entry(&self) -> &Entry {
        &self.slot.get().value
    }

    pub(in crate::conn::output::control) fn revision(&self) -> revision::Key {
        let slot = self.slot.get();
        revision::Key::new(self.slot.key().parts(), slot.revision)
    }

    pub(in crate::conn::output::control) fn owner<Kind>(&self) -> owner::Key<Kind> {
        owner::Key::new(self.slot.key().parts())
    }

    pub(in crate::conn::output::control) fn revise(mut self) -> Result<Revision<Self>, Self> {
        let Some(epoch) = self.slot.get().revision.checked_add(1) else {
            return Err(self);
        };
        self.slot.get_mut().revision = epoch;
        Ok(Revision(self))
    }

    pub(in crate::conn::output::control::journal) fn replace(&mut self, record: delivery::Control) {
        let old = control::kind(self.entry().record);
        let new = control::kind(record);
        match self.entry().status {
            Status::InFlight { epoch, .. } => self.leave_flight(epoch, new),
            Status::Queued => self.move_ready(old, new),
        }
        change(&mut self.queues.lanes, old, new);
        let entry = &mut self.slot.get_mut().value;
        entry.record = record;
        entry.status = Status::Queued;
    }

    fn move_ready(&mut self, old: Option<control::Lane>, new: Option<control::Lane>) {
        let Self { slot, queues } = self;
        match (old, new) {
            (Some(old), Some(new)) if old != new => {
                let source = old.bind(&queues.lanes.ready);
                let target = new.bind(&queues.lanes.ready);
                let owner = Move {
                    slot,
                    source,
                    target,
                };
                unsafe { keyed::Slot::from_source(depot::raw::Proof::new(owner)) }.transfer();
            }
            (Some(old), None) => {
                let source = old.bind(&queues.lanes.ready);
                let owner = Move {
                    slot,
                    source,
                    target: source,
                };
                unsafe { keyed::Slot::from_source(depot::raw::Proof::new(owner)) }.remove();
            }
            (None, Some(new)) => {
                let source = new.bind(&queues.lanes.ready);
                let owner = Move {
                    slot,
                    source,
                    target: source,
                };
                unsafe { keyed::Slot::from_source(depot::raw::Proof::new(owner)) }.push::<false>();
            }
            _ => return,
        }
        if let Some(old) = old
            && old.bind(&queues.lanes.ready).is_empty()
        {
            queues.lanes.ready_bits &= !old.bit();
        }
        if let Some(new) = new {
            queues.lanes.ready_bits |= new.bit();
        }
    }

    pub(in crate::conn::output::control) fn remove(mut self) {
        let entry = self.entry();
        let lane = control::kind(entry.record);
        match entry.status {
            Status::InFlight { epoch, .. } => return self.remove_flight(epoch, lane),
            Status::Queued => {}
        }
        self.move_ready(lane, None);
        self.reclaim(lane);
    }

    fn remove_flight(mut self, epoch: conn::Epoch, lane: Option<control::Lane>) {
        self.leave_flight(epoch, None);
        self.reclaim(lane);
    }

    fn leave_flight(&mut self, epoch: conn::Epoch, ready: Option<control::Lane>) {
        let Self { slot, queues } = self;
        let source = epoch.bind(&queues.flights.in_flight);
        let target = ready.map_or(source, |lane| lane.bind(&queues.lanes.ready));
        let owner = Move {
            slot,
            source,
            target,
        };
        let member = unsafe { keyed::Slot::from_source(depot::raw::Proof::new(owner)) };
        let cursor = epoch.bind_mut(&mut queues.flights.probe_cursor);
        if *cursor == Some(member.key()) {
            *cursor = member.successor().map(|live| project(live).0);
        }
        if let Some(lane) = ready {
            member.transfer();
            queues.lanes.ready_bits |= lane.bit();
        } else {
            member.remove();
        }
    }

    fn reclaim(self, lane: Option<control::Lane>) {
        change(&mut self.queues.lanes, lane, None);
        self.slot.remove();
    }

    /// Moves one queued hook to its epoch's in-flight chain.
    pub(in crate::conn::output::control::journal) fn dispatch(&mut self, epoch: conn::Epoch) {
        let Self { slot, queues } = self;
        let record = slot.get().value.record;
        let target = epoch.bind(&queues.flights.in_flight);
        if let Some(lane) = control::kind(record) {
            let bit = lane.bit();
            let source = lane.bind(&queues.lanes.ready);
            let owner = Move {
                slot,
                source,
                target,
            };
            unsafe { keyed::Slot::from_source(depot::raw::Proof::new(owner)) }.transfer();
            if source.is_empty() {
                queues.lanes.ready_bits &= !bit;
            }
        } else {
            let owner = Move {
                slot,
                source: target,
                target,
            };
            unsafe { keyed::Slot::from_source(depot::raw::Proof::new(owner)) }.push::<false>();
        }
        slot.get_mut().value.status = Status::InFlight {
            epoch,
            carriers: NonZero::<u16>::MIN,
            probe_round: queues.flights.probe_round(epoch),
        };
    }

    pub(in crate::conn::output::control::journal) fn probe(
        self,
        epoch: conn::Epoch,
        carriers: NonZero<u16>,
        round: u32,
    ) {
        let Self { mut slot, queues } = self;
        let source = epoch.bind(&queues.flights.in_flight);
        let member = unsafe {
            keyed::Slot::from_source(depot::raw::Proof::new(Move {
                slot: &mut slot,
                source,
                target: source,
            }))
        };
        let next = member.successor().map(|live| project(live).0);
        slot.get_mut().value.status = Status::InFlight {
            epoch,
            carriers,
            probe_round: round,
        };
        *epoch.bind_mut(&mut queues.flights.probe_cursor) = next;
    }

    pub(in crate::conn::output::control) fn lose(mut self) -> control::Retry {
        let entry = self.entry();
        let record = entry.record;
        let Status::InFlight {
            epoch,
            carriers: count,
            probe_round: round,
        } = entry.status
        else {
            return control::Retry::None;
        };
        if matches!(
            record,
            delivery::Control::PathValidation(_) | delivery::Control::PathResponse(_)
        ) {
            self.remove_flight(epoch, control::kind(record));
            return control::Retry::None;
        }
        if let Some(carriers) = NonZero::new(count.get() - 1) {
            self.slot.get_mut().value.status = Status::InFlight {
                epoch,
                carriers,
                probe_round: round,
            };
            return control::Retry::None;
        }
        self.leave_flight(epoch, control::kind(record));
        self.slot.get_mut().value.status = Status::Queued;
        match record {
            delivery::Control::DataBlocked(_) => control::Retry::Data,
            delivery::Control::StreamDataBlocked(id, _) => control::Retry::Stream(id),
            _ => control::Retry::None,
        }
    }
}

impl control::Pending {
    pub(in crate::conn) fn ack(&mut self, handle: revision::Key) -> control::Effect {
        let Some(slot) = self.storage.revision(handle) else {
            return control::Effect::None;
        };
        let entry = slot.entry();
        let Status::InFlight { epoch, .. } = entry.status else {
            return control::Effect::None;
        };
        let record = entry.record();
        let lane = control::kind(*record);
        let effect = match record {
            delivery::Control::ResetStream(stream, _, _) => control::Effect::RetireStream(*stream),
            delivery::Control::RetireConnectionId(serial) => {
                self.probe.ack_retire(*serial);
                control::Effect::None
            }
            _ => control::Effect::None,
        };
        slot.remove_flight(epoch, lane);
        effect
    }
}

/// Insert publishes a fresh slot; replace and remove retain a counted slot.
/// Exclusive ownership keeps each lane change paired with that same slot.
/// Counts stay within the admitted table's u16::MAX live slots.
fn change(lanes: &mut Lanes, old: Option<control::Lane>, new: Option<control::Lane>) {
    if old == new {
        return;
    }
    if let Some(lane) = old {
        let count = lane.bind(&lanes.kind_counts) - 1;
        *lane.bind_mut(&mut lanes.kind_counts) = count;
        if count == 0 {
            lanes.bits &= !lane.bit();
        }
    }
    if let Some(lane) = new {
        let count = lane.bind(&lanes.kind_counts) + 1;
        *lane.bind_mut(&mut lanes.kind_counts) = count;
        lanes.bits |= lane.bit();
    }
}

const _: () = {
    assert!(std::mem::size_of::<Move<'static, 'static, ()>>() == 3 * std::mem::size_of::<usize>());
    assert!(
        std::mem::size_of::<Option<Move<'static, 'static, ()>>>()
            == 3 * std::mem::size_of::<usize>()
    );
};
