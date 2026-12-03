use crate::conn::output::transmit;
use crate::errors::detail;
use o3::base::cell::region::Identity;

use std::{mem, time};

use dope::core::driver::schedule::clock;
use o3::mem::rc;

use crate::security::crypto;
use crate::stream::{release, send};
use crate::wire::{
    packet::cid,
    stream::{Direction, Id, Initiator},
    varint,
};
use crate::{conn, errors, stream};
use conn::life::status::phase::Close;
use conn::life::{self, status};
use conn::stream::recv::{credit, hold::Held};
use conn::stream::resident::slot::store::recv::map;
use conn::stream::resident::{Attach, Bind, Fault, Release};
use conn::stream::state::{receive::credits, resident::bindings, streams, transmit::queue};
use conn::stream::{Access as StreamAccess, Error, SendOutcome, Streams, abandon, id, resident};
use queue::plan::Target;
use send::admit;

#[repr(C)]
pub struct Access<'conn, 'd, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize = 1> {
    pub(in crate::conn) machine: &'conn mut conn::Machine<'d, DOMAIN, B, TRACKED>,
    brand: Identity<'conn>,
}

impl<'conn, 'd, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>
    Access<'conn, 'd, DOMAIN, B, TRACKED>
{
    pub(crate) fn new(
        machine: &'conn mut conn::Machine<'d, DOMAIN, B, TRACKED>,
        brand: Identity<'conn>,
    ) -> Self {
        Self { machine, brand }
    }

    pub(crate) const fn brand(&self) -> Identity<'conn> {
        self.brand
    }

    pub fn view(&self) -> status::View<'_, 'd, DOMAIN, B, TRACKED> {
        status::View::new(self.machine)
    }

    pub fn try_loss(&mut self, now: time::Instant) -> Result<(), conn::Timing> {
        self.machine.mark(conn::Effects::RECOVERY);
        self.machine.try_loss(now)
    }

    pub fn set_ready(&mut self, ready: bool) {
        let ready = ready && !self.machine.is_closing();
        self.machine.peer.reconcile.set_ready(ready);
    }

    pub fn ready(&mut self) {
        self.set_ready(true);
    }

    pub fn idle(&mut self) {
        self.set_ready(false);
    }

    pub fn set_deadline<'clock>(&mut self, due: Option<clock::Deadline<'clock>>) -> conn::Mutation {
        let due = match due {
            Some(due) if !self.machine.is_closing() => Some(due.into_raw()),
            _ => None,
        };
        let peer = &mut self.machine.peer;
        if peer.application_deadline == due && !peer.application_timeout {
            return conn::Mutation::Unchanged;
        }
        peer.application_deadline = due;
        peer.application_timeout = false;
        peer.reconcile.insert(conn::Effects::DEADLINE_EXACT);
        if due.is_some() {
            conn::Mutation::Replaced
        } else {
            conn::Mutation::Cleared
        }
    }

    pub fn try_datagram(&mut self, data: Vec<u8>) -> Result<(), errors::SendFailure<Vec<u8>>> {
        self.machine.try_datagram(data)
    }

    pub fn try_probe(&mut self, data: [u8; 8]) -> Result<(), conn::wire::path::probe::Error> {
        let state = self.view().state();
        if state != conn::State::Established {
            return Err(conn::wire::path::probe::Error::State { state, data });
        }
        self.machine.control.probe.try_probe(data, None)?;
        self.machine.mark(conn::Effects::TRANSMIT);
        Ok(())
    }

    pub fn cancel_probe(&mut self, data: [u8; 8]) {
        self.machine
            .control
            .cancel(data, &mut self.machine.peer.reconcile);
    }

    pub fn recv_datagram(&mut self) -> Option<B> {
        self.machine.recv_datagram()
    }

    pub(crate) fn has_stream_event(&self) -> bool {
        !self.machine.streams.events.is_empty()
    }

    pub(crate) fn has_datagram_input(&self) -> bool {
        !self.machine.receive.datagrams.is_empty()
    }

    pub fn close(&mut self, code: errors::Code, reason: Vec<u8>) {
        if self.machine.queue_close(Close::LocalApplication {
            error_code: code,
            reason,
        }) {
            self.machine.mark(conn::Effects::LIFECYCLE);
        }
    }

    pub fn try_saved(&mut self) -> Result<Option<life::Reconnect>, rc::Error> {
        let Some(route) = self.saved_route() else {
            return Ok(None);
        };
        self.machine.handshake.peer.try_saved(route)
    }

    pub(crate) fn take_final(&mut self) -> Option<life::Reconnect> {
        let route = self.saved_route()?;
        let (token, auth, peer) = self.machine.handshake.peer.take_final()?;
        Some(life::Reconnect::new(token, auth, peer, route))
    }

    fn saved_route(&self) -> Option<cid::Id> {
        self.machine
            .peer
            .transport_params
            .as_ref()?
            .identity()
            .initial()
            .copied()
    }

    fn can_send_streams(&self) -> bool {
        let machine = &*self.machine;
        match machine.egress.lifecycle.state {
            conn::State::Established => true,
            conn::State::Handshaking => {
                matches!(machine.peer.local, Initiator::Client)
                    && machine.handshake.keys.long.early().is_some()
                    && machine.peer.transport_params.is_some()
            }
            conn::State::Closing | conn::State::Draining | conn::State::Closed => false,
        }
    }

    pub fn open_handle(&mut self, dir: Direction) -> Result<resident::Handle<'conn>, Error> {
        let ready = self.can_send_streams();
        let local = self.machine.streams.open_local(
            dir,
            self.machine.peer.transport_params.as_ref(),
            ready,
        )?;
        let handle = resident::Handle::new(local);
        self.machine.mark(conn::Effects::STREAMS);
        Ok(handle)
    }

    pub fn open_bidi(&mut self) -> Result<id::Bidi<'conn>, Error> {
        let brand = self.brand;
        self.open_handle(Direction::Bidi)
            .map(|handle| id::Bidi::new(brand, handle.id()))
    }

    pub fn open_uni(&mut self) -> Result<id::Send<'conn>, Error> {
        let brand = self.brand;
        self.open_handle(Direction::Uni)
            .map(|handle| id::Send::new(brand, handle.id()))
    }

    pub fn send(&mut self, stream: id::Send<'conn>, data: &[u8]) -> Result<(), Error> {
        let ready = self.can_send_streams();
        self.machine.streams.send_bytes(
            stream.id(),
            data,
            self.machine.peer.transport_params.as_ref(),
            ready,
        )?;
        self.machine.mark(conn::Effects::STREAMS);
        Ok(())
    }

    pub fn try_send<W: send::raw::Batch<'d>>(
        &mut self,
        stream: id::Send<'conn>,
        owner: W,
    ) -> SendOutcome<W> {
        match self.try_admit(stream, owner) {
            admit::Outcome::Admitted(admitted) => {
                admitted.commit();
                SendOutcome::Accepted
            }
            admit::Outcome::Discarded(discarded) => {
                discarded.commit();
                SendOutcome::Accepted
            }
            admit::Outcome::Blocked { owner } => SendOutcome::Blocked(owner),
            admit::Outcome::Failed { owner, error } => SendOutcome::Failed { owner, error },
        }
    }

    pub fn try_admit<W: send::raw::Batch<'d>>(
        &mut self,
        stream: id::Send<'conn>,
        owner: W,
    ) -> admit::Outcome<'_, 'd, W, Error, TRACKED> {
        let ready = self.can_send_streams();
        let conn::Machine { streams, peer, .. } = &mut *self.machine;
        streams.prepare(
            stream.id(),
            owner,
            peer.transport_params.as_ref(),
            ready,
            &mut peer.reconcile,
        )
    }

    pub fn finish(&mut self, stream: id::Send<'conn>) -> Result<(), Error> {
        let ready = self.can_send_streams();
        self.machine.streams.send_fin(
            stream.id(),
            self.machine.peer.transport_params.as_ref(),
            ready,
        )?;
        self.machine.mark(conn::Effects::STREAMS);
        Ok(())
    }

    pub fn reset(
        &mut self,
        stream: id::Send<'conn>,
        code: crate::errors::Code,
    ) -> Result<(), Error> {
        self.reset_with(stream, code, &mut ())
    }

    pub fn reset_with<E: release::Sink>(
        &mut self,
        stream: id::Send<'conn>,
        code: crate::errors::Code,
        sink: &mut E,
    ) -> Result<(), Error> {
        self.reset_stream(stream.id(), code, sink)
    }

    fn reset_stream<T: Target, E: release::Sink>(
        &mut self,
        target: T,
        code: crate::errors::Code,
        sink: &mut E,
    ) -> Result<(), T::Error> {
        let id = target.id();
        let ready = self.can_send_streams();
        let machine = &mut *self.machine;
        machine.streams.validate(id, StreamAccess::Send, ready)?;
        if !machine.streams.is_send_done(id) {
            let stream = streams::Relative::new(id, machine.streams.local());
            let credit = queue::Entry::limit(machine.peer.transport_params.as_ref(), stream);
            let Streams { state, events } = &mut machine.streams;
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
                    &mut machine.control,
                    code,
                    events,
                    &mut machine.peer.reconcile,
                    sink,
                    (),
                );
            }
        }
        self.machine.mark(conn::Effects::STREAMS);
        Ok(())
    }

    pub fn abandon_with<E: release::Sink>(
        &mut self,
        stream: id::Send<'conn>,
        code: crate::errors::Code,
        sink: &mut E,
    ) -> Result<(), abandon::Error> {
        let id = stream.id();
        if !self.can_send_streams() {
            return Err(abandon::Error::Stream(Error::NotEstablished));
        }
        let conn::Machine {
            streams,
            control,
            peer,
            ..
        } = &mut *self.machine;
        let impact = streams
            .state
            .plan_stop(id)
            .map_err(|error| abandon::Error::Plan(error.into()))?;
        if impact.active {
            detail::Plan::try_capacity(
                detail::Slot::Send,
                impact.stream_slots,
                streams.state.transmit.map.vacancy(),
            )
            .map_err(abandon::Error::Plan)?;
            detail::Plan::try_capacity(
                detail::Slot::Resident,
                usize::from(impact.key.is_none()),
                streams.state.resident.available(),
            )
            .map_err(abandon::Error::Plan)?;
            let mut events = streams
                .events
                .try_reserve(impact.event_slots)
                .map_err(abandon::Error::Events)?;
            streams
                .state
                .try_stop(
                    impact.key,
                    id,
                    code,
                    peer.transport_params.as_ref(),
                    control,
                    &mut events,
                    &mut peer.reconcile,
                    sink,
                    (),
                )
                .map_err(abandon::Error::Stream)?;
        }
        self.machine.mark(conn::Effects::STREAMS);
        Ok(())
    }

    pub fn try_write<W: send::raw::Batch<'d>>(
        &mut self,
        handle: resident::Handle<'conn>,
        owner: W,
    ) -> admit::Outcome<'_, 'd, W, resident::Error, TRACKED> {
        let ready = self.can_send_streams();
        let conn::Machine { streams, peer, .. } = &mut *self.machine;
        streams.prepare(
            handle.local(),
            owner,
            peer.transport_params.as_ref(),
            ready,
            &mut peer.reconcile,
        )
    }

    pub fn try_reset<E: release::Sink>(
        &mut self,
        handle: resident::Handle<'conn>,
        code: crate::errors::Code,
        proof: &mut E,
    ) -> Result<(), resident::Error> {
        self.reset_stream(handle.local(), code, proof)
    }

    pub fn resolve_send(&self, id: Id) -> Result<id::Send<'conn>, Error> {
        StreamAccess::Send.check(id, self.machine.peer.local)?;
        Ok(id::Send::new(self.brand, id))
    }

    pub fn resolve_recv(&self, id: Id) -> Result<id::Receive<'conn>, Error> {
        StreamAccess::Receive.check(id, self.machine.peer.local)?;
        Ok(id::Receive::new(self.brand, id))
    }

    pub fn resolve_bidi(&self, id: Id) -> Result<id::Bidi<'conn>, Error> {
        if matches!(id.direction(), Direction::Uni) {
            return Err(Error::InvalidDirection);
        }
        Ok(id::Bidi::new(self.brand, id))
    }

    pub fn try_recv_eof(&self, handle: resident::Handle<'conn>) -> Result<bool, resident::Stale> {
        let local = handle.local();
        let streams = &self.machine.streams;
        Ok(streams
            .receive
            .map
            .try_find(local, &streams.resident)?
            .is_some_and(|resolved| resolved.state().is_eof())
            || streams.is_recv_done(local.id()))
    }

    pub fn try_attach(
        &mut self,
        handle: resident::Handle<'conn>,
    ) -> Result<Attach, resident::Stale> {
        let local = handle.local();
        let state = self.machine.streams.state.resident.binding();
        match state.entry(local)? {
            bindings::Entry::Vacant(vacant) => {
                vacant.attach();
                Ok(Attach::Added)
            }
            bindings::Entry::Unbound(_) | bindings::Entry::Bound(_) => Ok(Attach::Present),
        }
    }

    pub fn try_slot(
        &self,
        handle: resident::Handle<'conn>,
    ) -> Result<Option<u32>, resident::Stale> {
        self.machine
            .streams
            .state
            .resident
            .bound_slot(handle.local())
    }

    pub fn try_bind(&mut self, handle: resident::Handle<'conn>, slot: u32) -> Result<Bind, Fault> {
        let local = handle.local();
        let Some(slot) = bindings::Slot::new(slot) else {
            return Err(Fault::Slot { slot });
        };
        let state = self.machine.streams.state.resident.binding();
        match state.entry(local).map_err(Fault::Stale)? {
            bindings::Entry::Vacant(vacant) => {
                vacant.bind(slot);
                Ok(Bind::Added)
            }
            bindings::Entry::Unbound(unbound) => {
                unbound.bind(slot);
                Ok(Bind::Added)
            }
            bindings::Entry::Bound(bound) if bound.slot() == slot.get() => Ok(Bind::Present),
            bindings::Entry::Bound(bound) => Err(Fault::Bound {
                local,
                expected: slot.get(),
                actual: bound.slot(),
            }),
        }
    }

    pub fn try_unbind(&mut self, handle: resident::Handle<'conn>, slot: u32) -> Result<(), Fault> {
        self.bound_stream(handle, slot)?.unbind();
        Ok(())
    }

    pub fn try_retire(&mut self, handle: resident::Handle<'conn>, slot: u32) -> Result<(), Fault> {
        self.bound_stream(handle, slot)?.free();
        Ok(())
    }

    fn bound_stream(
        &mut self,
        handle: resident::Handle<'conn>,
        slot: u32,
    ) -> Result<bindings::Bound<'_>, Fault> {
        let local = handle.local();
        let state = self.machine.streams.state.resident.binding();
        match state.entry(local).map_err(Fault::Stale)? {
            bindings::Entry::Vacant(_) => Err(Fault::Vacant(local)),
            bindings::Entry::Unbound(_) => Err(Fault::Unbound(local)),
            bindings::Entry::Bound(bound) if bound.slot() == slot => Ok(bound),
            bindings::Entry::Bound(bound) => Err(Fault::Bound {
                local,
                expected: slot,
                actual: bound.slot(),
            }),
        }
    }

    pub fn try_release(
        &mut self,
        handle: resident::Handle<'conn>,
    ) -> Result<Release, resident::Stale> {
        let local = handle.local();
        let state = self.machine.streams.state.resident.binding();
        Ok(match state.entry(local)? {
            bindings::Entry::Vacant(_) => Release::Vacant,
            bindings::Entry::Unbound(unbound) => {
                unbound.free();
                Release::Unbound
            }
            bindings::Entry::Bound(bound) => Release::Bound(bound.free()),
        })
    }

    pub fn try_prepare(&mut self, handle: resident::Handle<'conn>) -> Result<(), resident::Error> {
        let ready = self.can_send_streams();
        self.machine.streams.try_prepare(
            handle.local(),
            self.machine.peer.transport_params.as_ref(),
            ready,
        )?;
        self.machine.mark(conn::Effects::STREAMS);
        Ok(())
    }

    pub fn resident_origin(&self) -> resident::Origin {
        self.machine.streams.state.receive.map.meta().origin()
    }

    pub fn resident_key(&self, id: Id) -> Option<resident::Key> {
        self.machine.streams.state.resident.key(id)
    }

    pub fn resident_handle(&self, id: Id) -> Option<resident::Handle<'conn>> {
        let key = self.resident_key(id)?;
        Some(resident::Handle::new(resident::Local::new(id, key)))
    }

    pub fn resident_handle_key(&self, key: resident::Key) -> Option<resident::Handle<'conn>> {
        let id = self.resident_id(key)?;
        Some(resident::Handle::new(resident::Local::new(id, key)))
    }

    pub fn resident_id(&self, key: resident::Key) -> Option<Id> {
        self.machine.streams.state.resident.id(key)
    }

    pub fn resident_owner(
        &self,
        origin: resident::Origin,
    ) -> Result<resident::Owner<'conn>, resident::Foreign> {
        let current = self.resident_origin();
        if origin != current {
            return Err(resident::Foreign::new(current, origin));
        }
        Ok(resident::Owner::new(self.brand))
    }

    pub fn bind_resident(
        &self,
        owner: resident::Owner<'conn>,
        local: resident::Local,
    ) -> Result<resident::Handle<'conn>, resident::Stale> {
        self.machine.streams.state.resident.try_id(local)?;
        Ok(owner.handle(local))
    }
    pub fn is_recv_eof(&self, stream: id::Receive<'conn>) -> bool {
        self.machine.streams.is_recv_eof(stream.id())
    }

    pub fn recv(
        &mut self,
        id: id::Receive<'conn>,
        dst: &mut Vec<u8>,
    ) -> Result<usize, stream::Capacity> {
        let id = id.id();
        let value = 'read: {
            if self.machine.is_closing() {
                break 'read Ok(0);
            }
            let ctrl = &mut self.machine.control;
            let Streams { state, events } = &mut self.machine.streams;
            let local = state.local();
            let base = state
                .receive
                .initial_stream_data
                .credit(streams::Relative::new(id, local));
            let mut slots = state.receive.map.parts();
            let map::Slot::Occupied(mut slot) = slots.entry(map::Id::new(id), &state.resident)
            else {
                break 'read Ok(0);
            };
            let value = slot.borrow().read(dst);
            let free = match &value {
                Ok(count) => *count as u64,
                Err(_) => 0,
            };
            let retired = slot.finish(base, free, ctrl, &mut state.resident, events);
            state.finish_receive::<true>(free, retired, ctrl);
            value
        };
        self.machine.mark(conn::Effects::STREAMS);
        value
    }

    pub fn recv_buffer(&mut self, id: id::Receive<'conn>) -> Option<B> {
        let id = id.id();
        let value = 'read: {
            if self.machine.is_closing() {
                break 'read None;
            }
            let ctrl = &mut self.machine.control;
            let Streams { state, events } = &mut self.machine.streams;
            let local = state.local();
            let base = state
                .receive
                .initial_stream_data
                .credit(streams::Relative::new(id, local));
            let mut slots = state.receive.map.parts();
            let map::Slot::Occupied(mut slot) = slots.entry(map::Id::new(id), &state.resident)
            else {
                break 'read None;
            };
            let (value, free) = match slot.borrow().read_buffer() {
                Some((buffer, count)) => (Some(buffer), count as u64),
                None => (None, 0),
            };
            let retired = slot.finish(base, free, ctrl, &mut state.resident, events);
            state.finish_receive::<true>(free, retired, ctrl);
            value
        };
        self.machine.mark(conn::Effects::STREAMS);
        value
    }

    fn hold_parts(&mut self, id: crate::wire::stream::Id) -> (Option<map::Held<B>>, bool) {
        if self.machine.is_closing() {
            return (None, false);
        }
        let value;
        let retired = {
            let ctrl = &mut self.machine.control;
            let Streams { state, events } = &mut self.machine.streams;
            let conn::stream::State {
                resident: table,
                receive: recv,
                ..
            } = state;
            let mut slots = recv.map.parts();
            let map::Slot::Occupied(mut slot) = slots.entry(map::Id::new(id), table) else {
                return (None, false);
            };
            value = slot.hold();
            if value.0.is_none() && value.1 {
                slot.finish(varint::VarInt::ZERO, 0, ctrl, table, events)
            } else {
                None
            }
        };
        self.machine
            .streams
            .state
            .finish_receive::<false>(0, retired, &mut self.machine.control);
        value
    }

    fn hold_prepared(
        &mut self,
        local: resident::Local,
    ) -> Result<(Option<map::Held<B>>, bool), resident::Stale> {
        let closing = self.machine.is_closing();
        let value;
        let retired = {
            let ctrl = &mut self.machine.control;
            let Streams { state, events } = &mut self.machine.streams;
            let conn::stream::State {
                resident: table,
                receive: recv,
                ..
            } = state;
            let mut slots = recv.map.parts();
            let slot = slots.try_prepared(local, table)?;
            if closing {
                return Ok((None, false));
            }
            let map::Slot::Occupied(mut slot) = slot else {
                return Ok((None, false));
            };
            value = slot.hold();
            if value.0.is_none() && value.1 {
                slot.finish(varint::VarInt::ZERO, 0, ctrl, table, events)
            } else {
                None
            }
        };
        self.machine
            .streams
            .state
            .finish_receive::<false>(0, retired, &mut self.machine.control);
        Ok(value)
    }

    pub fn hold(&mut self, id: id::Receive<'conn>) -> Option<Held<'conn, B>> {
        let held = self.hold_parts(id.id()).0;
        self.machine.mark(conn::Effects::STREAMS);
        held.map(|held| Held::new(held, self.brand()))
    }

    pub fn hold_eof(&mut self, id: id::Receive<'conn>) -> (Option<Held<'conn, B>>, bool) {
        let (held, eof) = self.hold_parts(id.id());
        self.machine.mark(conn::Effects::STREAMS);
        let held = held.map(|held| Held::new(held, self.brand()));
        (held, eof || self.machine.streams.is_recv_done(id.id()))
    }

    pub fn try_hold(
        &mut self,
        handle: resident::Handle<'conn>,
    ) -> Result<Option<Held<'conn, B>>, resident::Stale> {
        let (held, _) = self.hold_prepared(handle.local())?;
        self.machine.mark(conn::Effects::STREAMS);
        Ok(held.map(|held| Held::new(held, self.brand())))
    }

    pub fn try_hold_eof(
        &mut self,
        handle: resident::Handle<'conn>,
    ) -> Result<(Option<Held<'conn, B>>, bool), resident::Stale> {
        let (held, eof) = self.hold_prepared(handle.local())?;
        self.machine.mark(conn::Effects::STREAMS);
        let held = held.map(|held| Held::new(held, self.brand()));
        Ok((held, eof || self.machine.streams.is_recv_done(handle.id())))
    }

    pub fn stop(
        &mut self,
        id: id::Receive<'conn>,
        code: errors::Code,
    ) -> Result<(), conn::stream::Error> {
        let available = self.can_send_streams();
        let value =
            self.machine
                .streams
                .stop_sending(id.id(), code, available, &mut self.machine.control);
        if value.is_ok() {
            self.machine.mark(conn::Effects::STREAMS);
        }
        value
    }

    pub fn try_stop(
        &mut self,
        handle: resident::Handle<'conn>,
        code: errors::Code,
    ) -> Result<(), resident::Error> {
        let id = self
            .machine
            .streams
            .state
            .resident
            .try_id(handle.local())
            .map_err(resident::Error::Stale)?;
        let available = self.can_send_streams();
        let value = self
            .machine
            .streams
            .stop_sending(id, code, available, &mut self.machine.control)
            .map_err(resident::Error::Stream);
        if value.is_ok() {
            self.machine.mark(conn::Effects::STREAMS);
        }
        value
    }

    pub(in crate::conn) fn commit_conn(
        &mut self,
        credit: credit::Credit<'conn>,
    ) -> credit::Credit<'conn, credit::Local> {
        self.release_conn(credit.len());
        credit.into_stream()
    }

    fn release_conn(&mut self, bytes: usize) {
        if bytes != 0 {
            self.machine
                .streams
                .state
                .receive
                .connection_window
                .release(bytes as u64);
        }
        self.machine.mark(conn::Effects::STREAMS);
    }

    pub(in crate::conn) fn commit_merge(&mut self, merge: map::Merge<'_>) {
        self.release_conn(merge.incoming_len());
        merge.commit();
    }

    pub(in crate::conn) fn is_origin<T>(&self, proof: &credits::Receipt<T>) -> bool {
        proof.belongs_to(self.machine.streams.state.receive.map.meta())
    }

    pub fn poll_event(&mut self) -> Option<conn::stream::event::Item<'conn>> {
        if self.machine.is_closing() {
            return None;
        }
        let raw = self.machine.streams.poll_event()?;
        let event = conn::stream::event::Item::bind(self.brand(), raw);
        self.machine.mark(conn::Effects::NOTIFY);
        Some(event)
    }
}

impl<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>
    Access<'_, 'd, DOMAIN, B, TRACKED>
{
    pub fn update_keys(&mut self, now: clock::Moment<'d>) -> Result<(), conn::Error> {
        let now = now.into_raw();
        if self.machine.is_closing() {
            return Err(conn::Error::KeyUpdate);
        }
        let (_, pto) = self.machine.try_pto()?;
        let ready = self.machine.egress.lifecycle.handshake_confirmed;
        if let Err(error) = self.machine.handshake.keys.update(ready, now, pto) {
            if matches!(
                error,
                conn::Error::Timing(_)
                    | conn::Error::Crypto(crypto::Error::KeyDimensions { .. })
                    | conn::Error::AeadLimitReached
            ) {
                self.machine.reject(&error);
            }
            return Err(error);
        }
        self.machine.mark(conn::Effects::TRANSMIT);
        Ok(())
    }
}

const _: () = {
    type Machine = conn::Machine<'static, 0, Vec<u8>>;
    assert!(
        mem::size_of::<Access<'static, 'static, 0, Vec<u8>>>() == mem::size_of::<&mut Machine>()
    );
    assert!(
        mem::align_of::<Access<'static, 'static, 0, Vec<u8>>>() == mem::align_of::<&mut Machine>()
    );
    assert!(!mem::needs_drop::<Access<'static, 'static, 0, Vec<u8>>>());
};

impl<'d, const DOMAIN: u8, B: stream::Recv> Access<'_, 'd, DOMAIN, B, 0> {
    pub fn recv_packet(
        &mut self,
        work: &mut conn::Workspace,
        bytes: &mut [u8],
        now: time::Instant,
    ) -> Result<(), conn::Error> {
        self.machine.recv(work, bytes, now)
    }

    pub fn send_output(
        &mut self,
        now: time::Instant,
    ) -> (
        Vec<crate::wire::packet::long::retry::Suffix>,
        Result<(), transmit::Error>,
    ) {
        self.machine.send(now)
    }

    pub fn send_into<'a>(
        &mut self,
        bytes: &'a mut Vec<u8>,
        ranges: &'a mut Vec<std::ops::Range<u16>>,
        now: time::Instant,
        packets: usize,
        maximum: usize,
    ) -> (
        impl ExactSizeIterator<Item = &'a mut [u8]> + use<'a, 'd, DOMAIN, B>,
        Result<(), transmit::Error>,
    ) {
        self.machine.send_into(bytes, ranges, now, packets, maximum)
    }
}
