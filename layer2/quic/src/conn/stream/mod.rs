use crate::wire::varint;
use o3::base::cell::region;
use state::transmit::queue;

pub use state::transmit::queue::plan::{Admission, Discard};

pub mod abandon;
mod build;
pub mod event;
pub mod id;
pub mod recv;
pub mod resident;
pub(crate) mod state;

use std::{mem, ops};

pub use build::Build;
use control::owner;
use event::queue::{Pending, Permit, Popped, Push};
use o3::alloc::VecExt as _;
use o3::{alloc, base::num::bounded, depot::capacity::Shortage};
use resident::slot;
use resident::slot::store::recv::map;
use state::{
    receive,
    resident::{Capacity, Table},
    streams, transmit,
};

use crate::{
    conn,
    conn::{
        life::options,
        machine::storage::capacity,
        output::{control, control::journal, control::kind, delivery},
        stream::state::{receive::credits, streams::closed},
    },
    errors,
    proto::param,
    stream,
    stream::{
        release,
        send::{Overflow, admit},
    },
    wire::stream::{Direction, Id, Initiator},
};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Error {
    NotEstablished,
    /// The send half rejected the nonempty input without retaining it.
    Discarded(admit::Cause),
    PeerLimit,
    Allocation {
        error: alloc::Error,
        requested: usize,
    },
    Capacity,
    Chunks(Shortage),
    Demand(Overflow),
    IdOverflow,
    InvalidDirection,
    InvalidStream,
    ValueOutOfRange,
}

impl From<queue::budget::Denied> for Error {
    fn from(error: queue::budget::Denied) -> Self {
        match error {
            queue::budget::Denied::Blocked => Self::Capacity,
            queue::budget::Denied::TooLarge => Self::ValueOutOfRange,
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub enum SendOutcome<T> {
    Accepted,
    Blocked(T),
    Failed { owner: T, error: Error },
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Event {
    Writable,
    Readable {
        id: Id,
    },
    Reset {
        id: Id,
        error_code: crate::errors::Code,
    },
    Stopped {
        id: Id,
        error_code: crate::errors::Code,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct BoundEvent<'conn> {
    event: Event,
    key: Option<resident::Key>,
    brand: region::Identity<'conn>,
}

impl<'conn> BoundEvent<'conn> {
    pub(in crate::conn) const fn new(
        brand: region::Identity<'conn>,
        event: Event,
        key: Option<resident::Key>,
    ) -> Self {
        Self { event, key, brand }
    }

    pub const fn event(self) -> Event {
        self.event
    }

    pub const fn key(self) -> Option<resident::Key> {
        self.key
    }

    pub const fn handle(self) -> Option<resident::Handle<'conn>> {
        let id = match self.event {
            Event::Writable => return None,
            Event::Readable { id } | Event::Reset { id, .. } | Event::Stopped { id, .. } => id,
        };
        let Some(key) = self.key else {
            return None;
        };
        Some(resident::Handle::new(resident::Local::new(id, key)))
    }
}

#[derive(Clone, Copy)]
pub(super) enum Access {
    Receive,
    Send,
}

impl Access {
    pub(in crate::conn) fn check(self, id: Id, local: Initiator) -> Result<(), Error> {
        let allowed = if matches!(id.direction(), Direction::Bidi) {
            true
        } else {
            match self {
                Self::Send => id.initiator() == local,
                Self::Receive => id.initiator() != local,
            }
        };
        if allowed {
            Ok(())
        } else {
            Err(Error::InvalidDirection)
        }
    }
}

#[derive(Clone, Copy)]
pub(in crate::conn) struct Count(bounded::raw::U32<0, { conn::MAX_STREAMS as u32 }>);

impl Count {
    pub(in crate::conn) const fn from_u64(value: u64) -> Option<Self> {
        Self::from_usize(value as usize)
    }

    pub(in crate::conn) const fn from_usize(value: usize) -> Option<Self> {
        const { assert!(conn::MAX_STREAMS <= u32::MAX as u64) };
        match bounded::raw::U32::from_usize(value) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }

    pub(in crate::conn) const fn get(self) -> usize {
        self.0.into_usize()
    }

    pub(in crate::conn) const fn bounded(
        self,
    ) -> bounded::raw::U32<0, { conn::MAX_STREAMS as u32 }> {
        self.0
    }
}

#[derive(Clone, Copy)]
pub(in crate::conn) struct Capacities {
    resident: Capacity,
    send: slot::Capacity,
    receive: map::Limit,
    closed: closed::Plan,
}

impl Capacities {
    pub(in crate::conn) const fn new(local: [Count; 2], initial: [Count; 2]) -> Self {
        let closed = closed::Plan::new([local[0], initial[0], initial[1], initial[0]]);
        let send = slot::Capacity::new([local[0], local[1], initial[0]]);
        let receive = map::Limit::new([local[0], initial[0], initial[1]]);
        let resident = Capacity::new([local[0], local[1], initial[0], initial[1]]);
        Self {
            resident,
            send,
            receive,
            closed,
        }
    }
}

pub(super) struct Streams<'d, B: stream::Recv> {
    pub(super) state: State<'d, B>,
    pub(super) events: Pending,
}

pub(super) struct State<'d, B: stream::Recv> {
    pub(super) resident: Table,
    pub(super) transmit: transmit::State<'d>,
    pub(super) receive: receive::State<B>,
    pub(super) closed: closed::Set,
    pub(super) peer_initiated: Peer,
    pub(super) local_initiated: Local,
}

impl<'d, B: stream::Recv> ops::Deref for Streams<'d, B> {
    type Target = State<'d, B>;

    fn deref(&self) -> &Self::Target {
        &self.state
    }
}

impl<'d, B: stream::Recv> ops::DerefMut for Streams<'d, B> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.state
    }
}

pub(super) struct Peer {
    opened_count: [u64; 2],
    pub(super) max: [bounded::U64<0, { conn::MAX_STREAM_COUNT }>; 2],
    pub(super) published: [bounded::U64<0, { conn::MAX_STREAM_COUNT }>; 2],
    pub(super) initial_max: [Count; 2],
    pub(super) closed: [u32; 2],
    pub(super) max_streams: [Option<owner::Key<kind::MaxStreams>>; 2],
}

impl Peer {
    fn new(initial: [Count; 2]) -> Self {
        let max = initial.map(|value| bounded::U64::clamp(value.get() as u64));
        Self {
            opened_count: [0; 2],
            max,
            published: max,
            initial_max: initial,
            closed: [0; 2],
            max_streams: [None; 2],
        }
    }

    fn is_open(&self, stream: streams::Relative) -> bool {
        stream.number() < *stream.direction().bind(&self.opened_count)
    }

    fn open_through(&mut self, stream: streams::Relative) {
        let dir = stream.direction();
        let count = stream.number().saturating_add(1);
        let opened = dir.bind_mut(&mut self.opened_count);
        *opened = (*opened).max(count);
    }
}

pub(super) struct Local {
    pub(super) next: [Id; 2],
    pub(super) peer_max: [u64; 2],
    pub(super) opened: [u64; 2],
    pub(super) active: [u64; 2],
    pub(super) capacity: [u64; 2],
}

impl Local {
    pub(in crate::conn) fn all_allowed(&self) -> bool {
        self.opened
            .iter()
            .zip(self.peer_max)
            .all(|(&opened, limit)| opened <= limit)
    }

    pub(in crate::conn) fn allows(&self, stream: streams::Relative) -> bool {
        !stream.is_local() || stream.number() < *stream.direction().bind(&self.peer_max)
    }
}

impl<'d, B: stream::Recv> Streams<'d, B> {
    pub(super) fn try_new(
        local: Initiator,
        journal: capacity::Capacity<capacity::Stream>,
        flow: options::Flow<'_>,
        limits: options::Limits,
    ) -> Result<Self, Build> {
        use crate::conn::stream::state::transmit::queue;

        let meta = credits::Meta::try_new().map_err(Build::Origin)?;
        let Capacities {
            resident,
            send,
            receive,
            closed,
        } = limits.capacities();
        let [bidi_cap, uni_cap] = limits.local();
        let send_map = queue::Map::try_new(&limits, send)?;
        let recv_map =
            map::Map::try_new(receive, limits.recv_parts(), meta).map_err(Build::Receive)?;
        let closed = closed::Set::try_new(closed).map_err(Build::Closed)?;
        let events = Pending::try_new(limits.events()).map_err(Build::Events)?;
        let capacity = [bidi_cap.get() as u64, uni_cap.get() as u64];
        Ok(Self {
            state: State {
                resident: Table::try_new(resident).map_err(Build::Resident)?,
                transmit: transmit::State::new(
                    Vec::try_new(conn::STREAM_SCHEDULE_CAPACITY).map_err(Build::Schedule)?,
                    send_map,
                    journal,
                ),
                receive: receive::State {
                    map: recv_map,
                    connection_window: credits::Flow::new(flow.initial_data()),
                    initial_stream_data: receive::Limits::new([
                        flow.local_bidi(),
                        flow.remote_bidi(),
                        flow.stream_uni(),
                    ]),
                    max_data: None,
                },
                closed,
                peer_initiated: Peer::new(limits.peer()),
                local_initiated: Local {
                    next: match local {
                        Initiator::Client => [Id::from_u8(0), Id::from_u8(2)],
                        Initiator::Server => [Id::from_u8(1), Id::from_u8(3)],
                    },
                    peer_max: [0; 2],
                    opened: [0; 2],
                    active: [0; 2],
                    capacity,
                },
            },
            events,
        })
    }

    pub(in crate::conn) fn poll_event(&mut self) -> Option<Event> {
        loop {
            let popped = self.events.pop()?;
            if self.retire(popped) {
                return Some(popped.event());
            }
        }
    }

    pub(in crate::conn) fn finish_mux(&mut self, accept: bool) {
        if let Some(popped) = self.events.finish(accept) {
            self.retire(popped);
        }
    }

    fn retire(&mut self, popped: Popped) -> bool {
        let State {
            resident, receive, ..
        } = &mut self.state;
        match popped {
            Popped::Writable => {}
            Popped::Reset { key, id, .. } => {
                if let Some(key) = key {
                    let Some(event) = resident.event::<false>().held(key, id) else {
                        return false;
                    };
                    event.release();
                }
            }
            Popped::Readable { key, id, index } => {
                if !matches!(
                    receive.map.deliver(resident, key, index, id),
                    map::Delivery::Applied
                ) {
                    return false;
                }
            }
            Popped::Stopped { key, id, .. } => {
                let Some(event) = resident.event::<true>().held(key, id) else {
                    return false;
                };
                event.release();
            }
        }
        true
    }
}

impl<'d, B: stream::Recv> State<'d, B> {
    pub(in crate::conn) const fn local(&self) -> Initiator {
        self.local_initiated.next[0].initiator()
    }

    pub(in crate::conn) fn open_peer(&mut self, id: Id) {
        let stream = streams::Relative::new(id, self.local());
        if !stream.is_local() {
            self.peer_initiated.open_through(stream);
        }
    }

    pub(in crate::conn) fn validate(&self, id: Id, access: Access) -> Result<(), conn::Error> {
        if !self.can_access(id, access) {
            return Err(conn::Error::StreamState);
        }
        Ok(())
    }

    pub(in crate::conn) fn try_peer(&self, id: Id, access: Access) -> Result<(), conn::Error> {
        let stream = streams::Relative::new(id, self.local());
        if stream.is_local() {
            return self.validate(id, access);
        }
        let dir = stream.direction();
        if matches!(dir, Direction::Uni) && matches!(access, Access::Send) {
            return Err(conn::Error::StreamState);
        }
        if stream.number() >= dir.bind(&self.peer_initiated.published).get() {
            return Err(conn::Error::StreamLimit);
        }
        Ok(())
    }

    pub(in crate::conn) fn can_access(&self, id: Id, access: Access) -> bool {
        let stream = streams::Relative::new(id, self.local());
        let dir = stream.direction();
        if stream.is_local() {
            let opened = stream.number() < *dir.bind(&self.local_initiated.opened);
            if !opened || matches!(dir, Direction::Uni) && matches!(access, Access::Receive) {
                return false;
            }
        } else if !self.peer_initiated.is_open(stream)
            || matches!(dir, Direction::Uni) && matches!(access, Access::Send)
        {
            return false;
        }
        true
    }

    pub(in crate::conn) fn is_recv_eof(&self, id: Id) -> bool {
        self.receive
            .map
            .find(map::Id::new(id), &self.resident)
            .is_some_and(|resolved| resolved.state().is_eof())
            || self.is_recv_done(id)
    }

    pub(in crate::conn) fn is_recv_done(&self, id: Id) -> bool {
        closed::Half::try_receive(id, self.local()).is_some_and(|half| self.closed.contains(half))
    }

    pub(in crate::conn) fn is_send_done(&self, id: Id) -> bool {
        closed::Half::try_send(id, self.local()).is_some_and(|half| self.closed.contains(half))
    }

    pub(in crate::conn) fn close_recv(&mut self, id: Id, ctrl: &mut control::Pending) {
        let stream = streams::Relative::new(id, self.local());
        let dir = stream.direction();
        let local = stream.is_local()
            && matches!(dir, Direction::Bidi)
            && stream.number() < *dir.bind(&self.local_initiated.opened)
            && self.transmit.map.find(id, &self.resident).is_none();
        let count = if local {
            let Some(count) = self.local_initiated.active[0].checked_sub(1) else {
                return;
            };
            Some(count)
        } else {
            None
        };
        let Some(half) = closed::Half::try_receive(id, self.local()) else {
            return;
        };
        if self.closed.insert(half) != closed::Insertion::Inserted {
            return;
        }
        if !stream.is_local() && (matches!(dir, Direction::Uni) || self.is_send_done(id)) {
            self.release_peer(dir, ctrl);
        } else if let Some(count) = count {
            self.local_initiated.active[0] = count;
        }
    }

    pub(in crate::conn::stream) fn retire_send(
        &mut self,
        events: &mut Pending,
        id: Id,
        ctrl: &mut control::Pending,
    ) {
        let local = self.local();
        let stream = streams::Relative::new(id, local);
        let dir = stream.direction();
        if stream.is_local() {
            if matches!(dir, Direction::Uni)
                || closed::Half::try_receive(id, local)
                    .is_some_and(|half| self.closed.contains(half))
            {
                let active = dir.bind_mut(&mut self.local_initiated.active);
                let Some(count) = active.checked_sub(1) else {
                    return;
                };
                *active = count;
                return;
            }
        } else if matches!(dir, Direction::Bidi) {
            let closed = self.is_recv_done(id);
            let half = closed::Half::peer_send(id);
            if self.closed.insert(half) == closed::Insertion::Inserted && closed {
                self.release_peer(Direction::Bidi, ctrl);
            }
            if closed {
                return;
            }
        }
        let Self {
            resident: table,
            receive: recv,
            ..
        } = self;
        let mut slots = recv.map.parts();
        let map::Slot::Occupied(slot) = slots.entry(map::Id::new(id), table) else {
            return;
        };
        if !slot.state().is_eof() || slot.state().is_reset() {
            return;
        }
        match slot.try_reclaim() {
            Ok(mut reclaim) => {
                reclaim.cancel_read(events, table);
                reclaim.remove(table, ctrl);
            }
            Err(slot) => {
                slot.retain(ctrl);
                return;
            }
        }
        self.close_recv(id, ctrl);
    }

    pub(in crate::conn) fn finish_receive<const CONNECTION: bool>(
        &mut self,
        free: u64,
        retired: Option<Id>,
        ctrl: &mut control::Pending,
    ) {
        if CONNECTION && free != 0 {
            self.receive.connection_window.release(free);
        }
        if let Some(id) = retired {
            self.close_recv(id, ctrl);
        }
    }

    pub(in crate::conn) fn try_credit(
        &mut self,
        id: Id,
        limit: varint::VarInt,
        params: Option<&param::Set>,
        ctrl: &mut control::Pending,
    ) -> Result<(), Error> {
        if self.is_send_done(id) {
            return Ok(());
        }
        let stream = streams::Relative::new(id, self.local());
        let mode = queue::Preparation::new(stream);
        let credit = queue::Entry::limit(params, stream);
        let State {
            resident: registry,
            transmit,
            ..
        } = self;
        let Some((_, entry)) = queue::prepare(
            &mut transmit.map.core,
            queue::Id::new(id),
            None,
            credit,
            mode,
            registry,
        )?
        else {
            return Ok(());
        };
        let mut occupied = queue::Occupied {
            entry,
            data: &mut transmit.map.data,
        };
        let credit = occupied.credit_mut();
        if limit > credit.limit() {
            credit.replace(limit, ctrl);
            occupied.refresh(true);
        }
        Ok(())
    }

    pub(in crate::conn) fn plan_stop(&self, id: Id) -> Result<queue::StopImpact, conn::Error> {
        self.try_peer(id, Access::Send)?;
        if self.is_send_done(id) {
            return Ok(queue::StopImpact::NONE);
        }
        let create = !streams::Relative::new(id, self.local()).is_local();
        let key = self.resident.key(id);
        if let Some(key) = key
            && self.transmit.map.find_key(key, &self.resident).is_some()
        {
            return Ok(queue::StopImpact {
                key: Some(key),
                active: true,
                event_slots: usize::from(!self.resident.has_event::<true>(key)),
                stream_slots: 0,
            });
        }
        Ok(if create {
            queue::StopImpact {
                key,
                active: true,
                event_slots: 1,
                stream_slots: 1,
            }
        } else {
            queue::StopImpact::NONE
        })
    }

    pub(in crate::conn) fn plan_credit(&self, id: Id) -> Result<usize, conn::Error> {
        self.try_peer(id, Access::Send)?;
        if self.is_send_done(id) {
            return Ok(0);
        }
        let create = !streams::Relative::new(id, self.local()).is_local();
        let active = self.transmit.map.find(id, &self.resident).is_some();
        Ok(usize::from(create && !active))
    }

    /// ACK processing may retire the sender after STOP admission.
    pub(in crate::conn) fn try_stop<I: Copy, E: release::Sink<I>, const TRACKED: usize>(
        &mut self,
        key: Option<resident::Key>,
        id: Id,
        error: errors::Code,
        params: Option<&param::Set>,
        ctrl: &mut control::Pending,
        events: &mut Permit<'_>,
        effects: &mut conn::Effects<TRACKED>,
        proof: &mut E,
        identity: I,
    ) -> Result<(), Error> {
        if self.is_send_done(id) {
            return Ok(());
        }
        let stream = streams::Relative::new(id, self.local());
        let credit = queue::Entry::limit(params, stream);
        let State {
            resident: registry,
            transmit,
            ..
        } = &mut *self;
        let (log, map) = (&mut transmit.deliveries, &mut transmit.map);
        let mode = queue::Preparation::new(stream);
        let Some((token, entry)) = queue::prepare(
            &mut map.core,
            queue::Id::new(id),
            key,
            credit,
            mode,
            registry,
        )?
        else {
            return Ok(());
        };
        {
            let mut occupied = queue::Occupied {
                entry,
                data: &mut map.data,
            };
            occupied.stop_reset(log, ctrl, error, events.events(), effects, proof, identity);
            if let Some((hold, event)) = registry.event::<true>().hold(token, id)
                && matches!(events.push_stopped(hold, token, id, error), Push::Rollback)
            {
                event.release();
            }
        }
        self.open_peer(id);
        Ok(())
    }

    fn release_peer(&mut self, dir: Direction, ctrl: &mut control::Pending) {
        let closed = *dir.bind(&self.peer_initiated.closed) + 1;
        let gate = (dir.bind(&self.peer_initiated.initial_max).bounded().get() / 2).max(1);
        if closed < gate {
            *dir.bind_mut(&mut self.peer_initiated.closed) = closed;
            return;
        }
        let current = *dir.bind(&self.peer_initiated.max);
        let next = current.get() + u64::from(closed);
        let next = bounded::U64::clamp(next);
        *dir.bind_mut(&mut self.peer_initiated.closed) = 0;
        if next > current {
            *dir.bind_mut(&mut self.peer_initiated.max) = next;
            let owner = dir.bind_mut(&mut self.peer_initiated.max_streams);
            match ctrl
                .storage
                .revise(owner, delivery::Control::MaxStreams(dir, next))
            {
                Ok(()) => self.receive.map.clear_stream(dir),
                Err(journal::Error::Vacant | journal::Error::Revision(_)) => {
                    self.receive.map.mark_streams(dir);
                }
            }
        }
    }
}

const _: () = assert!(mem::size_of::<Event>() == 3 * mem::size_of::<u64>());
const _: () = assert!(mem::size_of::<BoundEvent<'static>>() == 4 * mem::size_of::<u64>());
const _: () = assert!(mem::size_of::<Capacities>() == 5 * mem::size_of::<u32>());
const _: () = assert!(mem::size_of::<Peer>() == 10 * mem::size_of::<u64>());
const _: () = {
    assert!(mem::size_of::<Streams<'static, Vec<u8>>>() == 106 * mem::size_of::<usize>());
    assert!(mem::size_of::<State<'static, Vec<u8>>>() == 100 * mem::size_of::<usize>());
};
