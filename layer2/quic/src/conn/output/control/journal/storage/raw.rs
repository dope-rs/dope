use crate::conn::output::control::journal::storage::{Set, Slot, Status};
use crate::conn::output::{control, delivery};
use crate::conn::stream::state::transmit::log::acks;
use crate::conn::{
    self,
    machine::storage::compact,
    stream::{self, event::queue, resident::slot::store::recv::map::Map, state::receive},
};
use crate::stream::{Recv, release};
use control::journal::State;
use control::{owner, revision};
use o3::depot::{
    self,
    arena::slab::key::{Generation, Handle, Parts},
    index::Initialized,
    queue::links,
};
use std::num::NonZero;

/// # Safety
/// The index is initialized in this unchanged control root.
pub(in crate::conn::output::control) unsafe fn entry(
    set: &Set,
    index: links::Index,
) -> (revision::Key, &Slot) {
    let (epoch, slot) = compact::raw::Core::project(unsafe {
        depot::raw::Proof::<_, Initialized<()>>::new((&set.slots, index))
    });
    let key = revision::Key::new(Parts::new(index.raw(), epoch), slot.revision);
    (key, slot)
}

/// Every initialized row retains its own hook through these short operations.
unsafe impl depot::raw::Hooks for Set {
    unsafe fn hook_raw(&self, index: links::Index) -> &links::Hook {
        &compact::raw::Core::project(unsafe {
            depot::raw::Proof::<_, Initialized<()>>::new((&self.slots, index))
        })
        .1
        .hook
    }
}

/// # Safety
/// This unchanged root retains one admitted vacancy.
pub(super) unsafe fn insert<Kind>(set: &mut Set, record: delivery::Control) -> owner::Key<Kind> {
    let lane = control::kind(record);
    let parts = {
        let live = unsafe {
            compact::raw::insert::<_, control::Tag, _, (), { owner::MAX }>(&mut set.slots, record)
        };
        live.key().parts()
    };
    let index = unsafe { depot::raw::Word::from_offset(parts.index() as usize) };
    unsafe { move_ready(set, index, None, lane) };
    change(set, None, lane);
    owner::Key::new(parts)
}

/// # Safety
/// The retained row and next revision come from this root's classification.
pub(super) unsafe fn replace_at(
    set: &mut Set,
    index: links::Index,
    next: Generation<{ revision::MAX }>,
    record: delivery::Control,
) {
    let (old, status) = {
        let (_, slot) = unsafe { entry(set, index) };
        (control::kind(slot.record), slot.status)
    };
    let new = control::kind(record);
    match status {
        Status::InFlight { .. } => unsafe { leave_flight(set, index, new) },
        Status::Queued => unsafe { move_ready(set, index, old, new) },
    }
    change(set, old, new);
    let mut live = unsafe {
        compact::raw::project::<_, control::Tag, { owner::MAX }, ()>(&mut set.slots, index)
    };
    let slot = compact::raw::write(&mut live);
    slot.revision = next;
    slot.record = record;
    slot.status = Status::Queued;
}

unsafe fn move_ready(
    set: &mut Set,
    index: links::Index,
    old: Option<control::Lane>,
    new: Option<control::Lane>,
) {
    if old == new {
        return;
    }
    if let Some(lane) = old {
        unsafe { depot::raw::Hooks::<0>::chain_unlink(set, lane.bind(&set.ready), index) };
        if lane.bind(&set.ready).is_empty() {
            set.ready_bits &= !lane.bit();
        }
    }
    if let Some(lane) = new {
        unsafe { depot::raw::Hooks::<0>::chain_push(set, lane.bind(&set.ready), index) };
        set.ready_bits |= lane.bit();
    }
}

unsafe fn leave_flight(set: &mut Set, index: links::Index, ready: Option<control::Lane>) {
    let next = unsafe { entry(set, index) }.1.hook.next_index();
    let cursor = &mut set.flight.cursor;
    if *cursor == Some(index) {
        *cursor = next;
    }
    let detached = unsafe { depot::raw::Hooks::<0>::chain_unlink(set, &set.flight.chain, index) };
    if let Some(lane) = ready {
        unsafe { depot::raw::Hooks::<0>::push(set, detached, lane.bind(&set.ready)) };
        set.ready_bits |= lane.bit();
    }
}

/// # Safety
/// The index, lane and status belong to this retained row.
pub(super) unsafe fn remove_at(
    set: &mut Set,
    index: links::Index,
    lane: Option<control::Lane>,
    status: Status,
) {
    match status {
        Status::InFlight { .. } => unsafe { leave_flight(set, index, None) },
        Status::Queued => unsafe { move_ready(set, index, lane, None) },
    }
    change(set, lane, None);
    let live = unsafe {
        compact::raw::project::<_, control::Tag, { owner::MAX }, ()>(&mut set.slots, index)
    };
    compact::raw::discard(live);
}

fn change(set: &mut Set, old: Option<control::Lane>, new: Option<control::Lane>) {
    if old == new {
        return;
    }
    if let Some(lane) = old {
        let count = lane.bind(&set.kind_counts) - 1;
        *lane.bind_mut(&mut set.kind_counts) = count;
        if count == 0 {
            set.bits &= !lane.bit();
        }
    }
    if let Some(lane) = new {
        let count = lane.bind(&set.kind_counts) + 1;
        *lane.bind_mut(&mut set.kind_counts) = count;
        set.bits |= lane.bit();
    }
}

pub(in crate::conn) fn arm(pending: &mut control::Pending) {
    let set = &mut pending.storage;
    let flight = &mut set.flight;
    let cycle = flight.round;
    let next = if let Some(next) = cycle.checked_add(1) {
        next
    } else {
        for index in 0..set.slots.initialized().raw() {
            let Some((epoch, _)) = set.slots.entry_at(index) else {
                continue;
            };
            let key = Handle::<control::Tag, { owner::MAX }>::from_parts(Parts::new(index, epoch));
            let mut live =
                unsafe { depot::raw::Proof::<_, Initialized<()>>::new((&mut set.slots, key)) };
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

/// # Safety
/// This emission retains the original revision, record and encoded state.
pub(in crate::conn::output) unsafe fn commit<B: Recv>(
    pending: &mut control::Pending,
    key: revision::Key,
    state: State,
    receive: &mut receive::State<B>,
    peer: &mut stream::Peer,
) {
    let set = &mut pending.storage;
    let parts = key.parts().0;
    let handle = Handle::<control::Tag, { owner::MAX }>::from_parts(parts);
    let record = {
        let live =
            unsafe { depot::raw::Proof::<_, Initialized<()>>::new((&mut set.slots, handle)) };
        compact::raw::read(&live).record
    };
    match record {
        delivery::Control::MaxData(limit) => receive.connection_window.publish(limit),
        delivery::Control::MaxStreamData(_, handle, limit) => {
            let live = unsafe { depot::raw::Proof::new((&mut receive.map, handle)) };
            Map::publish(live, limit);
        }
        delivery::Control::MaxStreams(dir, limit) => {
            *dir.bind_mut(&mut peer.published) = limit;
        }
        _ => {}
    }
    let index = unsafe { depot::raw::Word::from_offset(parts.index() as usize) };
    let status = match state {
        State::Ready => {
            let flight = &set.flight;
            if let Some(lane) = control::kind(record) {
                let chain = lane.bind(&set.ready);
                let detached = unsafe { depot::raw::Hooks::<0>::chain_unlink(set, chain, index) };
                unsafe { depot::raw::Hooks::<0>::push(set, detached, &flight.chain) };
                if chain.is_empty() {
                    set.ready_bits &= !lane.bit();
                }
            } else {
                unsafe { depot::raw::Hooks::<0>::chain_push(set, &flight.chain, index) };
            }
            Status::InFlight {
                carriers: NonZero::<u16>::MIN,
                probe_round: flight.round,
            }
        }
        State::Probe { carriers, round } => {
            let next = unsafe { entry(set, index) }.1.hook.next_index();
            set.flight.cursor = next;
            Status::InFlight {
                carriers,
                probe_round: round,
            }
        }
    };
    let mut live =
        unsafe { depot::raw::Proof::<_, Initialized<()>>::new((&mut set.slots, handle)) };
    compact::raw::write(&mut live).status = status;
}

pub(in crate::conn) fn ack<B, J, E>(
    pending: &mut control::Pending,
    handle: revision::Key,
    streams: &mut stream::State<'_, B>,
    events: &mut queue::Pending,
    evidence: &mut E,
    identity: J,
) -> Result<(), conn::Error>
where
    B: Recv,
    J: Copy,
    E: release::Sink<J>,
{
    let (parts, revision) = handle.parts();
    let Some(slot) = pending.storage.slots.get(parts.index(), parts.generation()) else {
        return Ok(());
    };
    if slot.revision != revision {
        return Ok(());
    }
    let status = slot.status;
    let Status::InFlight { .. } = status else {
        return Ok(());
    };
    let record = slot.record;
    let retire = match record {
        delivery::Control::ResetStream(id, _, _) => Some(id),
        delivery::Control::RetireConnectionId(serial) => {
            pending.probe.ack_retire(serial);
            None
        }
        _ => None,
    };
    let index = unsafe { depot::raw::Word::from_offset(parts.index() as usize) };
    unsafe { remove_at(&mut pending.storage, index, control::kind(record), status) };
    if let Some(id) = retire {
        acks::retire_reset(streams, events, id, pending, evidence, identity)?;
    }
    Ok(())
}

pub(in crate::conn) fn lose<B: Recv>(
    pending: &mut control::Pending,
    handle: revision::Key,
    streams: &mut stream::State<'_, B>,
) {
    let (parts, revision) = handle.parts();
    let Some(slot) = pending.storage.slots.get(parts.index(), parts.generation()) else {
        return;
    };
    if slot.revision != revision {
        return;
    }
    let Status::InFlight {
        carriers,
        probe_round: round,
    } = slot.status
    else {
        return;
    };
    let record = slot.record;
    let status = slot.status;
    let index = unsafe { depot::raw::Word::from_offset(parts.index() as usize) };
    if matches!(
        record,
        delivery::Control::PathValidation(_) | delivery::Control::PathResponse(_)
    ) {
        unsafe { remove_at(&mut pending.storage, index, control::kind(record), status) };
        return;
    }
    let status = if let Some(carriers) = NonZero::new(carriers.get() - 1) {
        Status::InFlight {
            carriers,
            probe_round: round,
        }
    } else {
        unsafe { leave_flight(&mut pending.storage, index, control::kind(record)) };
        Status::Queued
    };
    let key = Handle::<control::Tag, { owner::MAX }>::from_parts(parts);
    let mut live =
        unsafe { depot::raw::Proof::<_, Initialized<()>>::new((&mut pending.storage.slots, key)) };
    compact::raw::write(&mut live).status = status;
    if matches!(status, Status::Queued) {
        match record {
            delivery::Control::DataBlocked(_) => streams.transmit.retry_data(),
            delivery::Control::StreamDataBlocked(id, _) => {
                streams.transmit.wake_stream(id, &streams.resident);
            }
            _ => {}
        }
    }
}
