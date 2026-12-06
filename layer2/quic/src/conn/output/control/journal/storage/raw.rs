use crate::conn::output::control::journal::storage::{Set, Slot, Status};
use crate::conn::output::{control, delivery};
use crate::conn::stream::state::transmit::log::acks;
use crate::conn::{
    self,
    machine::storage::compact,
    stream::{
        event::queue,
        resident::slot::store::recv::map::Map,
        state::{self, receive},
    },
};
use crate::stream::{Recv, release};
use control::journal::State;
use control::{owner, revision};
use o3::depot::{
    self,
    arena::slab::key::{Generation, Parts},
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
        depot::raw::Proof::<_, Initialized<()>>::new((&set.rows.slots, index))
    });
    let key = revision::Key::new(Parts::new(index.raw(), epoch), slot.revision);
    (key, slot)
}

/// # Safety
/// This exact journal retains the occupied index through its final edit or reclamation.
pub(super) unsafe fn occupied(
    set: &mut Set,
    index: links::Index,
) -> compact::raw::Occupied<'_, Slot, Generation<{ owner::MAX }>> {
    let live =
        unsafe { depot::raw::Proof::<_, Initialized<()>>::new(((&mut set.rows.slots, ()), index)) };
    compact::raw::Core::project_mut(live).0
}

/// Every initialized row retains its own hook through these short operations.
unsafe impl depot::raw::Hooks for compact::raw::Core<Slot, Generation<{ owner::MAX }>> {
    unsafe fn hook_raw(&self, index: links::Index) -> &links::Hook {
        &compact::raw::Core::project(unsafe {
            depot::raw::Proof::<_, Initialized<()>>::new((self, index))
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
            compact::raw::insert::<_, control::Tag, _, (), { owner::MAX }>(
                &mut set.rows.slots,
                record,
            )
        };
        live.key().parts()
    };
    let index = unsafe { depot::raw::Word::from_offset(parts.index() as usize) };
    unsafe { move_ready(set, index, None, lane) };
    set.rows.change(&mut set.bits, None, lane);
    owner::Key::new(parts)
}

/// # Safety
/// The retained row and next revision come from this root's classification.
pub(super) unsafe fn replace_at(
    set: &mut Set,
    index: links::Index,
    (old, status): (Option<control::Lane>, Status),
    next: Generation<{ revision::MAX }>,
    record: delivery::Control,
) {
    let new = control::kind(record);
    match status {
        Status::InFlight { .. } => unsafe { leave_flight(set, index, new) },
        Status::Queued => unsafe { move_ready(set, index, old, new) },
    }
    set.rows.change(&mut set.bits, old, new);
    let mut live = unsafe { occupied(set, index) };
    let slot = live.value_mut();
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
    let slots = &set.rows.slots;
    let hook = unsafe { depot::raw::Hooks::<0>::hook_raw(slots, index) };
    let vacant = if let Some(lane) = old {
        let chain = lane.bind(&set.ready);
        let (vacant, _) = unsafe { chain.detach_hook::<false, 0, _>(slots, index, hook) };
        if chain.is_empty() {
            set.ready_bits &= !lane.bit();
        }
        vacant
    } else {
        links::Detached::from_source(unsafe { depot::raw::Proof::new((hook, index)) })
    };
    if let Some(lane) = new {
        unsafe { depot::raw::Hooks::<0>::push(slots, vacant, lane.bind(&set.ready)) };
        set.ready_bits |= lane.bit();
    }
}

unsafe fn leave_flight(set: &mut Set, index: links::Index, ready: Option<control::Lane>) {
    let slots = &set.rows.slots;
    let hook = unsafe { depot::raw::Hooks::<0>::hook_raw(slots, index) };
    if set.flight.cursor == Some(index) {
        set.flight.cursor = hook.next_index();
    }
    let (detached, _) = unsafe {
        set.flight
            .chain
            .detach_hook::<false, 0, _>(slots, index, hook)
    };
    if let Some(lane) = ready {
        unsafe { depot::raw::Hooks::<0>::push(slots, detached, lane.bind(&set.ready)) };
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
    set.rows.change(&mut set.bits, lane, None);
    unsafe { occupied(set, index) }.discard();
}

/// # Safety
/// This emission retains the original revision, record and encoded state.
pub(in crate::conn::output) unsafe fn commit<B: Recv>(
    set: &mut Set,
    key: revision::Key,
    state: State,
    receive: &mut receive::State<B>,
    peer: &mut state::Peer,
) {
    let parts = key.parts().0;
    let index = unsafe { depot::raw::Word::from_offset(parts.index() as usize) };
    let slots = &set.rows.slots;
    let (_, slot) = compact::raw::Core::project(unsafe {
        depot::raw::Proof::<_, Initialized<()>>::new((slots, index))
    });
    let record = slot.record;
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
    let status = match state {
        State::Ready => {
            let flight = &set.flight;
            if let Some(lane) = control::kind(record) {
                let chain = lane.bind(&set.ready);
                let (detached, _) =
                    unsafe { chain.detach_hook::<false, 0, _>(slots, index, &slot.hook) };
                unsafe { depot::raw::Hooks::<0>::push(slots, detached, &flight.chain) };
                if chain.is_empty() {
                    set.ready_bits &= !lane.bit();
                }
            } else {
                unsafe { flight.chain.link_back::<0, _>(slots, index, &slot.hook) };
            }
            Status::InFlight {
                carriers: NonZero::<u16>::MIN,
                probe_round: flight.round,
            }
        }
        State::Probe { carriers, round } => {
            set.flight.cursor = slot.hook.next_index();
            Status::InFlight {
                carriers,
                probe_round: round,
            }
        }
    };
    unsafe { occupied(set, index) }.value_mut().status = status;
}

fn carrier(
    set: &Set,
    handle: revision::Key,
) -> Option<(links::Index, &delivery::Control, NonZero<u16>, u32)> {
    let (parts, revision) = handle.parts();
    let (index, slot) = set.rows.locate(parts)?;
    if slot.revision != revision {
        return None;
    }
    let Status::InFlight {
        carriers,
        probe_round: round,
    } = slot.status
    else {
        return None;
    };
    Some((index, &slot.record, carriers, round))
}

pub(in crate::conn) fn ack<B, J, E>(
    pending: &mut control::State,
    handle: revision::Key,
    streams: &mut state::State<'_, B>,
    events: &mut queue::Pending,
    evidence: &mut E,
    identity: J,
) -> Result<(), conn::Error>
where
    B: Recv,
    J: Copy,
    E: release::Sink<J>,
{
    let Some((index, &record, carriers, round)) = carrier(&pending.storage, handle) else {
        return Ok(());
    };
    let status = Status::InFlight {
        carriers,
        probe_round: round,
    };
    let retire = match record {
        delivery::Control::ResetStream(id, _, _) => Some(id),
        delivery::Control::RetireConnectionId(serial) => {
            pending.probe.ack_retire(serial);
            None
        }
        _ => None,
    };
    unsafe { remove_at(&mut pending.storage, index, control::kind(record), status) };
    if let Some(id) = retire {
        acks::retire_reset(streams, events, id, pending, evidence, identity)?;
    }
    Ok(())
}

pub(in crate::conn) fn lose<B: Recv>(
    set: &mut Set,
    handle: revision::Key,
    streams: &mut state::State<'_, B>,
) {
    let Some((index, &record, carriers, round)) = carrier(set, handle) else {
        return;
    };
    let status = Status::InFlight {
        carriers,
        probe_round: round,
    };
    if matches!(
        record,
        delivery::Control::PathValidation(_) | delivery::Control::PathResponse(_)
    ) {
        unsafe { remove_at(set, index, control::kind(record), status) };
        return;
    }
    let status = if let Some(carriers) = NonZero::new(carriers.get() - 1) {
        Status::InFlight {
            carriers,
            probe_round: round,
        }
    } else {
        unsafe { leave_flight(set, index, control::kind(record)) };
        Status::Queued
    };
    unsafe { occupied(set, index) }.value_mut().status = status;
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
