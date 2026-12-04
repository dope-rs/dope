use crate::conn::stream::event::queue::{Pending, Popped};
use crate::conn::stream::resident::slot::store::recv::map;
use crate::conn::stream::state::{
    Access, Local, Peer, State, receive,
    receive::credits,
    resident::{events, table},
    streams,
    streams::closed,
    transmit,
    transmit::queue,
};
use crate::conn::stream::{Admission, Build, Capacities, Discard, Error, Event, resident};
use crate::conn::{
    self,
    life::options,
    life::options::capacity::{Capacity, Stream},
    output::control,
};
use crate::{
    errors,
    proto::param,
    stream::{
        self, release,
        send::{self, admit},
    },
    wire::stream::{Direction, Id, Initiator},
};
use o3::alloc::VecExt as _;
use queue::{Target, budget};
use std::{
    marker::PhantomData,
    mem,
    ops::{self, ControlFlow},
};

pub(in crate::conn) struct Streams<'d, B: stream::Recv> {
    pub(in crate::conn) state: State<'d, B>,
    pub(in crate::conn) events: Pending,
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

impl<'d, B: stream::Recv> Streams<'d, B> {
    pub(in crate::conn) fn try_new(
        local: Initiator,
        journal: Capacity<Stream>,
        flow: options::Flow<'_>,
        limits: options::Limits,
    ) -> Result<Self, Build> {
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
                resident: table::Table::try_new(resident).map_err(Build::Resident)?,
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
            if self.retire(popped).is_break() {
                return Some(popped.event());
            }
        }
    }

    pub(in crate::conn) fn finish_mux(&mut self, accept: bool) {
        if let Some(popped) = self.events.finish(accept) {
            let _ = self.retire(popped);
        }
    }

    fn retire(&mut self, popped: Popped) -> ControlFlow<()> {
        let State {
            resident, receive, ..
        } = &mut self.state;
        match popped {
            Popped::Writable => {}
            Popped::Reset { key, id, .. } => {
                if let Some(key) = key {
                    let Some(event) = events::State::<false>::new(resident).held(key, id) else {
                        return ControlFlow::Continue(());
                    };
                    event.release();
                }
            }
            Popped::Readable { key, id, index } => {
                if !matches!(
                    receive.map.deliver(resident, key, index, id),
                    map::Delivery::Applied
                ) {
                    return ControlFlow::Continue(());
                }
            }
            Popped::Stopped { key, id, .. } => {
                let Some(event) = events::State::<true>::new(resident).held(key, id) else {
                    return ControlFlow::Continue(());
                };
                event.release();
            }
        }
        ControlFlow::Break(())
    }
}

impl<'d, B: stream::Recv> Streams<'d, B> {
    pub(in crate::conn) fn cancel<I: Copy, E: release::Sink<I>, const TRACKED: usize>(
        &mut self,
        effects: &mut conn::Effects<TRACKED>,
        proof: &mut E,
        identity: I,
    ) {
        let Streams { state, events } = self;
        let transmit = &mut state.transmit;
        for index in (0..transmit.map.core.slot_count()).rev() {
            let Some(mut occupied) = transmit.map.at(index) else {
                continue;
            };
            occupied.close(
                &mut transmit.deliveries,
                release::Cause::Closed,
                events,
                effects,
                proof,
                identity,
            );
        }
    }
}

impl<'d, B: stream::Recv> Streams<'d, B> {
    pub(in crate::conn) fn validate(
        &self,
        id: Id,
        access: Access,
        ready: bool,
    ) -> Result<(), Error> {
        if !ready {
            return Err(Error::NotEstablished);
        }
        if !self.can_access(id, access) {
            return Err(Error::InvalidStream);
        }
        Ok(())
    }

    pub(in crate::conn) fn send_bytes(
        &mut self,
        id: Id,
        data: &[u8],
        params: Option<&param::Set>,
        ready: bool,
    ) -> Result<(), Error> {
        self.validate(id, Access::Send, ready)?;
        if data.is_empty() {
            return Ok(());
        }
        if self.is_send_done(id) {
            return Err(Error::Discarded(admit::Cause::PeerRetired));
        }
        let stream = streams::Relative::new(id, self.state.local());
        let state = &mut self.state;
        let (registry, transmit) = (&mut state.resident, &mut state.transmit);
        transmit.map.copy(id, data, params, stream, registry)
    }

    pub(in crate::conn) fn try_prepare(
        &mut self,
        local: resident::Local,
        params: Option<&param::Set>,
        ready: bool,
    ) -> Result<(), resident::Error> {
        let id = local.id();
        self.validate(id, Access::Send, ready)
            .map_err(resident::Error::Stream)?;
        if self.is_send_done(id) {
            return Ok(());
        }
        let stream = streams::Relative::new(id, self.state.local());
        let credit = queue::Entry::limit(params, stream);
        let state = &mut self.state;
        let (registry, transmit) = (&mut state.resident, &mut state.transmit);
        let _ = local.bind(
            &mut transmit.map.core,
            registry,
            credit,
            queue::Preparation::new(stream),
        )?;
        Ok(())
    }

    pub(in crate::conn) fn send_fin(
        &mut self,
        id: Id,
        params: Option<&param::Set>,
        ready: bool,
    ) -> Result<(), Error> {
        self.validate(id, Access::Send, ready)?;
        if self.is_send_done(id) {
            return Ok(());
        }
        let stream = streams::Relative::new(id, self.state.local());
        let state = &mut self.state;
        if let Some((_, mut occupied)) =
            state
                .transmit
                .map
                .prepare(id, None, stream, params, &mut state.resident)?
        {
            occupied.mark_fin();
        }
        Ok(())
    }

    pub(in crate::conn) fn stop_sending(
        &mut self,
        id: Id,
        error: errors::Code,
        ready: bool,
        control: &mut control::State,
    ) -> Result<(), Error> {
        self.validate(id, Access::Receive, ready)?;
        if !self.state.is_recv_done(id) {
            let state = &mut self.state;
            let (registry, receive) = (&mut state.resident, &mut state.receive);
            let mut slots = receive.map.parts();
            let Some(mut occupied) = slots.entry(id, registry).insert(registry) else {
                return Err(Error::Capacity);
            };
            occupied.stop(control, error);
        }
        Ok(())
    }

    /// The admitted peer count prevents reusing the final valid ID.
    pub(in crate::conn) fn open_local(
        &mut self,
        dir: Direction,
        params: Option<&param::Set>,
        ready: bool,
    ) -> Result<resident::Local, Error> {
        if !ready || params.is_none() {
            return Err(Error::NotEstablished);
        }
        let local = &self.state.local_initiated;
        let id = *dir.bind(&local.next);
        let raw = id.get();
        let opened = *dir.bind(&local.opened);
        if opened >= *dir.bind(&local.peer_max) {
            return Err(Error::PeerLimit);
        }
        if dir.bind(&local.active) >= dir.bind(&local.capacity) {
            return Err(Error::Capacity);
        }
        let active = *dir.bind(&local.active) + 1;
        let opened = opened + 1;
        let next = Id::new(raw + 4).unwrap_or(id);
        let stream = streams::Relative::new(id, self.state.local());
        let credit = queue::Entry::limit(params, stream);
        let state = &mut self.state;
        let (registry, transmit) = (&mut state.resident, &mut state.transmit);
        let Some((key, _)) = queue::prepare(
            &mut transmit.map.core,
            id,
            None,
            credit,
            queue::Preparation::Create,
            registry,
        )?
        else {
            return Err(Error::Capacity);
        };
        let local = &mut self.state.local_initiated;
        *dir.bind_mut(&mut local.next) = next;
        *dir.bind_mut(&mut local.opened) = opened;
        *dir.bind_mut(&mut local.active) = active;
        Ok(resident::Local::new(id, key))
    }
}

impl<'d, B: stream::Recv> Streams<'d, B> {
    pub(in crate::conn) fn reset<T: Target, E: release::Sink, const TRACKED: usize>(
        &mut self,
        target: T,
        code: errors::Code,
        sink: &mut E,
        peer: &mut conn::PeerState<TRACKED>,
        ready: bool,
        control: &mut control::State,
    ) -> Result<(), T::Error> {
        let id = target.into();
        self.validate(id, Access::Send, ready)?;
        if !self.is_send_done(id) {
            let stream = streams::Relative::new(id, self.local());
            let credit = queue::Entry::limit(peer.transport_params.as_ref(), stream);
            let Streams { state, events } = self;
            let transmit = &mut state.transmit;
            if let Some(entry) = target.bind(
                &mut transmit.map.core,
                &mut state.resident,
                credit,
                queue::Preparation::new(stream),
            )? {
                queue::Occupied {
                    entry,
                    data: &mut transmit.map.data,
                }
                .reset(
                    &mut transmit.deliveries,
                    control,
                    code,
                    events,
                    &mut peer.reconcile,
                    sink,
                    (),
                );
            }
        }
        peer.reconcile.insert(conn::Effects::STREAMS);
        Ok(())
    }

    pub(in crate::conn) fn prepare<'a, T, W, const TRACKED: usize>(
        &'a mut self,
        target: T,
        owner: W,
        peer: &'a mut conn::PeerState<TRACKED>,
        ready: bool,
    ) -> admit::Outcome<'a, 'd, W, T::Error, TRACKED>
    where
        T: Target,
        W: send::raw::Batch<'d>,
    {
        let params = peer.transport_params.as_ref();
        let effects = &mut peer.reconcile;
        let id = target.into();
        if let Err(error) = self.validate(id, Access::Send, ready) {
            return admit::Outcome::Failed {
                owner,
                error: error.into(),
            };
        }
        let finished = self.is_send_done(id);
        let state = &mut self.state;
        let local = &state.local_initiated;
        let map = &mut state.transmit.map;
        let queue::Map { core, data } = map;
        let table = &mut state.resident;
        let queue::Data {
            lanes,
            pending,
            budget,
            ..
        } = data;
        let cause = 'admit: {
            if finished {
                break 'admit admit::Cause::PeerRetired;
            }
            let (wire, resident, segments, chunks) = match owner.demand() {
                Ok(demand) => demand,
                Err(error) => {
                    return admit::Outcome::Failed {
                        owner,
                        error: Error::Demand(error.into()).into(),
                    };
                }
            };
            let charge = stream::Charge {
                wire_bytes: wire,
                resident_bytes: resident,
                segments,
            };
            let stream = streams::Relative::new(id, local.next[0].initiator());
            if let Err(denied) = budget.check(charge) {
                if let Some(cause) = target.terminal(core, table, stream.is_local()) {
                    break 'admit cause;
                }
                return match denied {
                    budget::Denied::Blocked => {
                        budget.block();
                        admit::Outcome::Blocked { owner }
                    }
                    budget::Denied::TooLarge => admit::Outcome::Failed {
                        owner,
                        error: Error::ValueOutOfRange.into(),
                    },
                };
            }
            let credit = queue::Entry::limit(params, stream);
            let mode = queue::Preparation::new(stream);
            let entry = match target.bind(core, table, credit, mode) {
                Ok(Some(entry)) => entry,
                Ok(None) => break 'admit admit::Cause::Retired,
                Err(error) => return admit::Outcome::Failed { owner, error },
            };
            let handle = queue::Handle::from_storage(entry.handle());
            if let Err(cause) = entry.get().open() {
                break 'admit cause;
            }
            let Some(append) = entry.get().pending.try_extend(charge.wire_bytes as u64) else {
                return admit::Outcome::Failed {
                    owner,
                    error: Error::ValueOutOfRange.into(),
                };
            };
            let Some(next) = pending.checked_add(charge.wire_bytes) else {
                return admit::Outcome::Failed {
                    owner,
                    error: Error::ValueOutOfRange.into(),
                };
            };
            if let Err(error) = lanes.check(chunks) {
                return admit::Outcome::Failed {
                    owner,
                    error: Error::Chunks(error).into(),
                };
            }
            return admit::Outcome::Admitted(Admission {
                owner: owner.admit(),
                map,
                handle,
                chunks,
                append,
                next,
                charge,
                effects: effects.as_mut(),
            });
        };
        admit::Outcome::Discarded(Discard {
            owner,
            cause,
            domain: PhantomData,
            effects: effects.as_mut(),
        })
    }
}

const _: () = assert!(mem::size_of::<Streams<'static, Vec<u8>>>() == 106 * mem::size_of::<usize>());
