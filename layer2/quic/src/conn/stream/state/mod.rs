use crate::conn::stream::{
    Error,
    event::queue::{Pending, Permit, Push},
    resident::Key,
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
    errors::{self, detail},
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

pub(in crate::conn) struct Stop {
    pub(in crate::conn) code: errors::Code,
    pub(in crate::conn) key: Option<Key>,
}

impl Stop {
    pub(in crate::conn) fn apply<
        B: stream::Recv,
        I: Copy,
        E: release::Sink<I>,
        const TRACKED: usize,
    >(
        &self,
        id: Id,
        state: &mut State<'_, B>,
        control: &mut control::State,
        events: &mut Permit<'_>,
        peer: &mut conn::PeerState<TRACKED>,
        observer: &mut release::Bound<'_, I, E>,
    ) -> Result<(), Error> {
        if state.is_send_done(id) {
            return Ok(());
        }
        let relative = streams::Relative::new(id, state.local());
        let transmit = &mut state.transmit;
        let Some((token, mut occupied)) = transmit.map.prepare(
            id,
            self.key,
            relative,
            peer.transport_params.as_ref(),
            &mut state.resident,
        )?
        else {
            return Ok(());
        };
        occupied.stop_reset(
            &mut transmit.deliveries,
            control,
            self.code,
            events.events(),
            &mut peer.reconcile,
            observer,
        );
        if let Some((hold, event)) = events::State::<true>::new(&mut state.resident).hold(token, id)
            && matches!(
                events.push_stopped(hold, token, id, self.code),
                Push::Rollback
            )
        {
            event.release();
        }
        state.open_peer(id);
        Ok(())
    }
}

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

    fn is_open<const CHECK_DIR: bool>(
        self,
        stream: streams::Relative,
        local: &Local,
        peer: &Peer,
    ) -> bool {
        (!CHECK_DIR || self.allows(stream))
            && if stream.is_local() {
                stream.number() < *stream.direction().bind(&local.opened)
            } else {
                peer.is_open(stream)
            }
    }

    pub(in crate::conn) fn validate<const CHECK_DIR: bool>(
        self,
        stream: streams::Relative,
        local: &Local,
        peer: &Peer,
        ready: bool,
    ) -> Result<(), Error> {
        if !ready {
            return Err(Error::NotEstablished);
        }
        if !self.is_open::<CHECK_DIR>(stream, local, peer) {
            return Err(Error::InvalidStream);
        }
        Ok(())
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
    pub(in crate::conn) initial_max: [conn::StreamCount; 2],
    pub(in crate::conn) closed: [u32; 2],
    pub(in crate::conn) max_streams: [Option<owner::Key<kind::MaxStreams>>; 2],
}

impl Peer {
    pub(super) fn new(initial: [conn::StreamCount; 2]) -> Self {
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

    pub(in crate::conn) fn open(&mut self, id: Id, local: Initiator) {
        let stream = streams::Relative::new(id, local);
        if !stream.is_local() {
            let dir = stream.direction();
            let count = stream.number() + 1;
            let opened = dir.bind_mut(&mut self.opened_count);
            *opened = (*opened).max(count);
        }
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

impl<B: stream::Recv> State<'_, B> {
    pub(in crate::conn) const fn local(&self) -> Initiator {
        self.local_initiated.next[0].initiator()
    }

    pub(in crate::conn) fn open_peer(&mut self, id: Id) {
        self.peer_initiated.open(id, self.local());
    }

    pub(in crate::conn) fn try_peer(&self, id: Id, access: Access) -> Result<(), detail::Access> {
        let stream = streams::Relative::new(id, self.local());
        let dir = stream.direction();
        if !access.allows(stream) {
            return Err(detail::Access::State);
        }
        if stream.is_local() {
            if stream.number() >= *dir.bind(&self.local_initiated.opened) {
                return Err(detail::Access::State);
            }
        } else if stream.number() >= dir.bind(&self.peer_initiated.published).get() {
            return Err(detail::Access::Limit);
        }
        Ok(())
    }

    pub(in crate::conn) fn can_access(&self, id: Id, access: Access) -> bool {
        let stream = streams::Relative::new(id, self.local());
        access.is_open::<true>(stream, &self.local_initiated, &self.peer_initiated)
    }

    pub(in crate::conn) fn has_recv_fin<const DELIVERED: bool>(&self, id: Id) -> bool {
        let received = self
            .resident
            .find::<false>(id)
            .and_then(|(_key, slot)| self.receive.map.current(slot))
            .is_some_and(|entry| {
                if DELIVERED {
                    entry.state().is_eof()
                } else {
                    entry.state().final_size().is_some()
                }
            });
        received || self.is_recv_done(id)
    }

    pub(in crate::conn) fn is_recv_done(&self, id: Id) -> bool {
        closed::Half::try_receive(id, self.local()).is_some_and(|half| self.closed.contains(half))
    }

    pub(in crate::conn) fn is_send_done(&self, id: Id) -> bool {
        self.closed.is_send_done(id, self.local())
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
        let Some(slot) = slots.get(id, table) else {
            return;
        };
        if !slot.state().is_eof() || slot.state().is_reset() {
            return;
        }
        match slot.try_reclaim() {
            Ok(reclaim) => reclaim.remove::<true>(table, ctrl, Some(events)),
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
            occupied.refresh();
        }
        Ok(())
    }

    pub(in crate::conn) fn plan_send(
        &self,
        id: Id,
        stop: bool,
    ) -> Result<Option<queue::Impact>, detail::Access> {
        self.try_peer(id, Access::Send)?;
        let local = streams::Relative::new(id, self.local()).is_local();
        if local && !stop || self.is_send_done(id) {
            return Ok(None);
        }
        let row = self.resident.lookup(id);
        if let Some((key, node)) = row
            && let Some(slot) = node.slot::<true>()
            && self.transmit.map.core().current(slot).is_some()
        {
            return Ok(stop.then(|| queue::Impact {
                key: Some(key),
                event: !node.has_event::<true>(),
                stream: false,
            }));
        }
        Ok((!local).then_some(queue::Impact {
            key: row.map(|row| row.0),
            event: stop,
            stream: true,
        }))
    }

    fn release_peer(&mut self, dir: Direction, ctrl: &mut control::State) {
        let closed = *dir.bind(&self.peer_initiated.closed) + 1;
        let gate = (dir.bind(&self.peer_initiated.initial_max).get() / 2).max(1);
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

const _: () = assert!(mem::size_of::<State<'static, Vec<u8>>>() == 96 * mem::size_of::<usize>());
