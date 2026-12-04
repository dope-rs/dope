use crate::conn::stream::{
    Count, Error,
    event::queue::{Pending, Permit, Push},
    resident::{Key, slot::store::recv::map},
    state::{
        resident::{events, table},
        streams::closed,
        transmit::queue,
    },
};
use crate::conn::{
    self,
    output::{
        control,
        control::{journal, kind, owner},
        delivery,
    },
};
use crate::{
    errors,
    proto::param,
    stream::{self, release},
    wire::{
        stream::{Direction, Id, Initiator},
        varint,
    },
};
use o3::base::num::bounded;
use std::mem;

pub(crate) mod receive;
pub(in crate::conn) mod resident;
pub(in crate::conn) mod streams;
pub(in crate::conn) mod transmit;

#[derive(Clone, Copy)]
pub(in crate::conn) enum Access {
    Receive,
    Send,
}

impl Access {
    fn allows(self, stream: streams::Relative) -> bool {
        matches!(stream.direction(), Direction::Bidi)
            || matches!(self, Self::Send) == stream.is_local()
    }

    pub(in crate::conn) fn check(self, id: Id, local: Initiator) -> Result<(), Error> {
        if self.allows(streams::Relative::new(id, local)) {
            Ok(())
        } else {
            Err(Error::InvalidDirection)
        }
    }
}

pub(in crate::conn) struct State<'d, B: stream::Recv> {
    pub(in crate::conn) resident: table::Table,
    pub(in crate::conn) transmit: transmit::State<'d>,
    pub(in crate::conn) receive: receive::State<B>,
    pub(in crate::conn) closed: closed::Set,
    pub(in crate::conn) peer_initiated: Peer,
    pub(in crate::conn) local_initiated: Local,
}

pub(in crate::conn) struct Peer {
    opened_count: [u64; 2],
    pub(in crate::conn) max: [bounded::U64<0, { conn::MAX_STREAM_COUNT }>; 2],
    pub(in crate::conn) published: [bounded::U64<0, { conn::MAX_STREAM_COUNT }>; 2],
    pub(in crate::conn) initial_max: [Count; 2],
    pub(in crate::conn) closed: [u32; 2],
    pub(in crate::conn) max_streams: [Option<owner::Key<kind::MaxStreams>>; 2],
}

impl Peer {
    pub(super) fn new(initial: [Count; 2]) -> Self {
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
        let count = stream.number() + 1;
        let opened = dir.bind_mut(&mut self.opened_count);
        *opened = (*opened).max(count);
    }
}

pub(in crate::conn) struct Local {
    pub(in crate::conn) next: [Id; 2],
    pub(in crate::conn) peer_max: [u64; 2],
    pub(in crate::conn) opened: [u64; 2],
    pub(in crate::conn) active: [u64; 2],
    pub(in crate::conn) capacity: [u64; 2],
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
        if !access.allows(stream) {
            return Err(conn::Error::StreamState);
        }
        if stream.number() >= dir.bind(&self.peer_initiated.published).get() {
            return Err(conn::Error::StreamLimit);
        }
        Ok(())
    }

    pub(in crate::conn) fn can_access(&self, id: Id, access: Access) -> bool {
        let stream = streams::Relative::new(id, self.local());
        access.allows(stream)
            && if stream.is_local() {
                stream.number() < *stream.direction().bind(&self.local_initiated.opened)
            } else {
                self.peer_initiated.is_open(stream)
            }
    }

    pub(in crate::conn) fn is_recv_eof(&self, id: Id) -> bool {
        self.resident
            .find::<false>(id)
            .and_then(|(_, slot)| self.receive.map.current(slot))
            .is_some_and(|resolved| resolved.state().is_eof())
            || self.is_recv_done(id)
    }

    pub(in crate::conn) fn is_recv_done(&self, id: Id) -> bool {
        closed::Half::try_receive(id, self.local()).is_some_and(|half| self.closed.contains(half))
    }

    pub(in crate::conn) fn is_send_done(&self, id: Id) -> bool {
        closed::Half::try_send(id, self.local()).is_some_and(|half| self.closed.contains(half))
    }

    pub(in crate::conn) fn close_recv(&mut self, id: Id, ctrl: &mut control::State) {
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
        ctrl: &mut control::State,
    ) {
        let local = self.local();
        let stream = streams::Relative::new(id, local);
        let dir = stream.direction();
        if stream.is_local() {
            if matches!(dir, Direction::Uni) || self.is_recv_done(id) {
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
        let map::Slot::Occupied(slot) = slots.entry(id, table) else {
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

    pub(in crate::conn) fn finish_recv<const CONNECTION: bool>(
        &mut self,
        free: u64,
        retired: Option<Id>,
        ctrl: &mut control::State,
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
        ctrl: &mut control::State,
    ) -> Result<(), Error> {
        if self.is_send_done(id) {
            return Ok(());
        }
        let stream = streams::Relative::new(id, self.local());
        let Some((_, mut occupied)) =
            self.transmit
                .map
                .prepare(id, None, stream, params, &mut self.resident)?
        else {
            return Ok(());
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
        key: Option<Key>,
        id: Id,
        error: errors::Code,
        params: Option<&param::Set>,
        ctrl: &mut control::State,
        events: &mut Permit<'_>,
        effects: &mut conn::Effects<TRACKED>,
        proof: &mut E,
        identity: I,
    ) -> Result<(), Error> {
        if self.is_send_done(id) {
            return Ok(());
        }
        let stream = streams::Relative::new(id, self.local());
        let map = &mut self.transmit.map;
        let Some((token, mut occupied)) =
            map.prepare(id, key, stream, params, &mut self.resident)?
        else {
            return Ok(());
        };
        occupied.stop_reset(
            &mut self.transmit.deliveries,
            ctrl,
            error,
            events.events(),
            effects,
            proof,
            identity,
        );
        if let Some((hold, event)) = events::State::<true>::new(&mut self.resident).hold(token, id)
            && matches!(events.push_stopped(hold, token, id, error), Push::Rollback)
        {
            event.release();
        }
        self.open_peer(id);
        Ok(())
    }

    fn release_peer(&mut self, dir: Direction, ctrl: &mut control::State) {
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
                Ok(()) => self.receive.map.meta.clear_stream(dir),
                Err(journal::Error::Vacant | journal::Error::Revision(_)) => {
                    self.receive.map.meta.mark_streams(dir);
                }
            }
        }
    }
}

const _: () = assert!(mem::size_of::<Peer>() == 10 * mem::size_of::<u64>());

const _: () = assert!(mem::size_of::<State<'static, Vec<u8>>>() == 100 * mem::size_of::<usize>());
