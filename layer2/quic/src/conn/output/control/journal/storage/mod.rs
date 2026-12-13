use crate::conn::output::{control, delivery};
use crate::conn::stream::state::transmit::log::acks;
use crate::conn::wire::path::origin;
use crate::conn::{
    self,
    stream::{
        event::queue,
        state::{self, receive},
    },
};
use crate::stream::{Recv, release};
use control::{journal::State, owner, revision};
use o3::depot::{
    arena::slab::{
        external,
        key::{Generation, Parts},
    },
    array::Index,
    map::keyed,
};
use std::{iter, num::NonZero};

pub(in crate::conn) mod changes;
mod lanes;
mod set;

pub(in crate::conn) use set::Set;

const LANES: usize = control::LANE_COUNT + 1;
const FLIGHT: Index<LANES> = Index::at::<{ control::LANE_COUNT }>();

type Epoch = Generation<{ owner::MAX }>;
type Version = Generation<{ revision::MAX }>;
type Id = external::Key<Epoch, control::Tag>;
type Table = keyed::Buckets<Slot, Epoch, control::Tag, LANES, 1, 0, ()>;
type Active<'a> = keyed::Dispatch<'a, Slot, Epoch, control::Tag, (), LANES, 0>;
type Preview<'a> = keyed::Preview<'a, Slot, Epoch, control::Tag, (), LANES, 0>;

fn key(parts: Parts<{ owner::MAX }>) -> Id {
    Id::new(parts.index(), parts.generation())
}

fn parts(id: Id) -> Parts<{ owner::MAX }> {
    Parts::new(id.index(), id.generation())
}

#[derive(Clone, Copy)]
pub(in crate::conn::output::control) enum Status {
    Queued,
    InFlight {
        carriers: NonZero<u16>,
        probe_round: u32,
    },
}

pub(in crate::conn::output::control) struct Slot {
    pub(in crate::conn::output::control) revision: Version,
    pub(in crate::conn::output::control) record: delivery::Control,
    pub(in crate::conn::output::control) status: Status,
}

impl Slot {
    fn next(&self) -> Result<Version, Version> {
        self.revision.checked_add(1).ok_or(self.revision)
    }
}

fn insert<Kind>(set: &mut Set, record: delivery::Control) -> owner::Key<Kind> {
    let lane = control::kind(&record);
    let Some(slot) = set.slots.vacant(()) else {
        unreachable!("vacancy");
    };
    let value = Slot {
        revision: Generation::MIN,
        record,
        status: Status::Queued,
    };
    let row = slot.insert(value, lane.map(|lane| lane.0.widen()));
    set.lanes.insert(lane);
    owner::Key::new(parts(row.view().key()))
}

pub(in crate::conn::output) fn commit<B: Recv>(
    set: &mut Set,
    handle: revision::Key,
    state: State,
    receive: &mut receive::State<B>,
    peer: &mut state::Peer,
) {
    let Ok(mut row) = set.slots.occupied(key(handle.parts().0)) else {
        unreachable!("emission");
    };
    let view = row.view();
    let record = &view.get().record;
    match *record {
        delivery::Control::MaxData(limit) => receive.connection_window.publish(limit),
        delivery::Control::MaxStreamData(_, handle, limit) => receive.map.publish(handle, limit),
        delivery::Control::MaxStreams(dir, limit) => {
            *dir.bind_mut(&mut peer.published) = limit;
        }
        _ => {}
    }
    let status = match state {
        State::Ready => {
            let lane = control::kind(record);
            row.transfer(FLIGHT);
            set.lanes.sent(&row, lane);
            Status::InFlight {
                carriers: NonZero::<u16>::MIN,
                probe_round: set.round,
            }
        }
        State::Probe { carriers, round } => {
            row.advance();
            Status::InFlight {
                carriers,
                probe_round: round,
            }
        }
    };
    row.get_mut().status = status;
}

fn carrier(slots: &mut Table, handle: revision::Key) -> Option<Active<'_>> {
    let (parts, revision) = handle.parts();
    let row = slots.occupied(key(parts)).ok()?;
    (row.view().get().revision == revision).then_some(row)
}

pub(in crate::conn) fn ack<B, J, E>(
    pending: &mut control::State,
    origin: &mut origin::State,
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
    let Some(row) = carrier(&mut pending.storage.slots, handle) else {
        return Ok(());
    };
    let view = row.view();
    let slot = view.get();
    if matches!(slot.status, Status::Queued) {
        return Ok(());
    }
    let retire = match slot.record {
        delivery::Control::ResetStream(id, _, _) => Some(id),
        delivery::Control::NewToken => {
            *origin.token() = None;
            None
        }
        delivery::Control::RetireConnectionId(serial) => {
            pending.probe.ack_retire(serial);
            None
        }
        _ => None,
    };
    pending.storage.lanes.remove(row);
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
    let Some(mut row) = carrier(&mut set.slots, handle) else {
        return;
    };
    let slot = row.get_mut();
    let Status::InFlight { carriers, .. } = &mut slot.status else {
        return;
    };
    let record = slot.record;
    if matches!(
        record,
        delivery::Control::PathValidation(_) | delivery::Control::PathResponse(_)
    ) {
        set.lanes.remove(row);
        return;
    }
    if let Some(rest) = NonZero::new(carriers.get() - 1) {
        *carriers = rest;
        return;
    }
    slot.status = Status::Queued;
    set.lanes.queue(&mut row, control::kind(&record));
    match record {
        delivery::Control::DataBlocked(_) => streams.transmit.retry_data(),
        delivery::Control::StreamDataBlocked(id, _) => {
            streams.transmit.wake_stream(id, &streams.resident);
        }
        _ => {}
    }
}

fn entry(row: Preview<'_>) -> (revision::Key, &Slot) {
    let slot = row.get();
    (revision::Key::new(parts(row.key()), slot.revision), slot)
}

pub(in crate::conn::output::control) fn ready<const MASK: u16, const ONLY: bool>(
    set: &Set,
) -> impl Iterator<Item = (revision::Key, &Slot)> {
    let mut bits = if ONLY && set.lanes.bits != MASK {
        0
    } else {
        set.lanes.ready & MASK
    };
    let mut next: Option<Preview<'_>> = None;
    iter::from_fn(move || {
        loop {
            if let Some(row) = next.take() {
                next = row.adjacent::<true>();
                return Some(entry(row));
            }
            if bits == 0 {
                return None;
            }
            let bit = 1 << bits.trailing_zeros();
            bits &= !bit;
            next = set
                .slots
                .end::<true>((), control::Lane::from_bit(bit)?.0.widen());
        }
    })
}

pub(in crate::conn::output::control) fn flight(
    set: &Set,
) -> impl Iterator<Item = (revision::Key, &Slot)> {
    let mut next = set.slots.probe(());
    iter::from_fn(move || {
        let row = next.take()?;
        next = row.adjacent::<false>();
        Some(entry(row))
    })
}
