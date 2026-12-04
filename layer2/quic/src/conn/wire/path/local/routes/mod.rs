pub(crate) mod raw;
mod slot;
mod timers;
mod tokens;

use crate::{
    client::{self, protocol},
    conn::{
        self, id,
        machine::Reset,
        output::transmit::permit,
        wire::{
            ingress,
            path::{local, reset},
        },
    },
    errors,
    proto::path::Peer,
    runtime::mux::{self, auth, handler, router},
    stream::{self, release},
    wire::packet::{cid, long, version::Negotiation},
};
use ingress::events;
use o3::{
    base::cell::region::Identity,
    buffer,
    depot::{capacity, queue::links},
};
use router::routing::issuer::Source as _;
use std::{net, pin, time};

pub(crate) use slot::{Notification, Slot};

/// Capacity pressure qualified by resident transports that can release it.
pub(crate) enum Admission {
    Available,
    Retained,
    Full,
}

pub(crate) struct Table<'d, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv> {
    pub(crate) registry: raw::Registry<'d, A, C, DOMAIN, B>,
    deadlines: timers::Timers,
    resets: tokens::Tokens,
    pub(crate) flush_blocked: usize,
}

impl<'d, A, C, const DOMAIN: u8, B> Table<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    pub(crate) fn try_new(
        slots: capacity::Limit<{ mux::MAX_CONNECTIONS }>,
        binding: &router::Binding<'d, A, DOMAIN>,
    ) -> Result<Self, router::Error> {
        Ok(Self {
            deadlines: timers::Timers::try_new(slots).map_err(router::Error::Deadlines)?,
            registry: raw::Registry::try_new(slots, binding)?,
            resets: tokens::Tokens::try_new(slots, &binding.issuer)?,
            flush_blocked: 0,
        })
    }

    pub(crate) fn notify<H>(
        &mut self,
        binding: &mut router::Binding<'d, A, DOMAIN>,
        handler: pin::Pin<&mut H>,
        at: <A::Identity as id::Temporal>::Observation,
    ) -> router::Step
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<A::Identity, DOMAIN>>,
    {
        let Some(index) = self.registry.pop::<{ mux::NOTIFY_QUEUE }>() else {
            return router::Step::Idle;
        };
        Identity::scope_mut(self, |brand, root| {
            let (slot, handle) = unsafe { root.registry.issued(index, binding.domain) };
            slot.notify(handler, brand, handle, at);
            root.settle(binding, index, at.into(), None);
            router::Step::Driven
        })
    }

    pub(crate) fn promote(&mut self, now: time::Instant) -> router::Step {
        let Some(index) = self.deadlines.due(now) else {
            return router::Step::Idle;
        };
        self.registry
            .sync_queue::<{ mux::REAP_QUEUE }>(index, Some(true));
        router::Step::Driven
    }

    pub(crate) fn retire<H>(
        &mut self,
        index: links::Index,
        handle: id::Handle<A::Identity, DOMAIN>,
        mut handler: pin::Pin<&mut H>,
        brand: Identity<'_>,
        now: time::Instant,
    ) where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<A::Identity, DOMAIN>>,
    {
        self.flush_blocked = 0;
        self.registry.unlink(index);
        self.resets.clear(index);
        self.deadlines.remove(index);
        let registry = &self.registry;
        registry.sync_queue::<{ mux::NOTIFY_QUEUE }>(index, Some(false));
        registry.sync_queue::<{ mux::FLUSH_QUEUE }>(index, Some(false));
        registry.sync_queue::<{ mux::REAP_QUEUE }>(index, Some(false));
        registry.sync_queue::<{ mux::APPLICATION_QUEUE }>(index, Some(false));
        registry.sync_queue::<{ mux::STREAM_QUEUE }>(index, Some(false));
        registry.sync_queue::<{ mux::DATAGRAM_QUEUE }>(index, Some(false));
        let (app, _tls) = {
            let storage =
                &mut unsafe { self.registry.entries.get_unchecked_mut(index.get()) }.value;
            let slot = unsafe { storage.project_mut() };
            if slot.flags.notification == Notification::Retained {
                self.registry.retained -= 1;
            }
            self.registry.active -= 1;
            (
                slot.take_app(handler.as_mut(), brand.reborrow(), handle),
                slot.tls.take(),
            )
        };
        let storage = &mut unsafe { self.registry.entries.get_unchecked_mut(index.get()) }.value;
        // SAFETY: Every initialized row authority has ended; topology was detached above.
        unsafe { storage.occupy() }.clear();
        if let Some(app) = app {
            H::close(
                handler.as_mut(),
                handler::Close::new(brand.reborrow(), now),
                app,
                handle,
            );
        }
        self.registry.release_row(index);
    }

    pub(crate) fn detect(&mut self, from: Peer, token: reset::Token, now: time::Instant) -> Reset {
        let mut result = Reset::Ignore;
        for index in self.resets.matches(token) {
            let slot = unsafe { self.registry.slot_mut(index) };
            match slot.conn.reset(Some(from), token) {
                Reset::Ignore => continue,
                Reset::Accept => slot.conn.peer.reconcile.insert(conn::Effects::LIFECYCLE),
            }
            self.deadlines.refresh(
                &mut self.registry,
                index,
                now,
                conn::DeadlineMode::Exact,
                None,
            );
            result = Reset::Accept;
        }
        result
    }

    pub(crate) fn publish_cids(
        &mut self,
        row: links::Index,
        local: (cid::Id, u64),
        alias: Option<(cid::Id, u64)>,
    ) {
        self.flush_blocked = 0;
        self.registry.publish_cids(row, local, alias);
    }

    pub(crate) fn settle(
        &mut self,
        binding: &mut router::Binding<'d, A, DOMAIN>,
        index: links::Index,
        now: time::Instant,
        output: Option<bool>,
    ) {
        let (dirty, notify, flush, app, retry, input) = {
            let slot = unsafe { self.registry.slot_mut(index) };
            let conn = &mut slot.conn;
            let retry = permit::reconcile(conn, now);
            if conn.egress.lifecycle.state != conn::State::Handshaking {
                slot.tls = None;
            }
            let dirty = conn.peer.reconcile.take();
            if dirty.is_empty() {
                return;
            }
            let closing = conn.egress.lifecycle.state.is_closing();
            let app = if closing { Some(false) } else { dirty.ready() };
            let input = if app.is_some() || dirty.contains(conn::Effects::NOTIFY) {
                Some((
                    !conn.streams.events.is_empty(),
                    !conn.receive.datagrams.is_empty(),
                ))
            } else {
                None
            };
            if dirty.contains(conn::Effects::ROUTING) {
                if let Some(active) = conn.path.ingress().peer() {
                    slot.peer_addr = active;
                }
            }
            let notify = if dirty.contains(conn::Effects::NOTIFY) {
                Some(if closing {
                    slot.connection.is_some()
                } else {
                    input.is_some_and(|(stream, datagram)| stream || datagram)
                        || (conn.egress.lifecycle.state == conn::State::Established
                            && slot.flags.notification != Notification::Ready)
                })
            } else {
                None
            };
            let flush = if dirty.contains(conn::Effects::OUTPUT) {
                Some(if conn.egress.lifecycle.state == conn::State::Closed {
                    false
                } else if let Some(output) = output {
                    output
                } else {
                    permit::deadline(conn, now).is_some_and(|deadline| deadline <= now)
                })
            } else {
                None
            };
            (dirty, notify, flush, app, retry, input)
        };
        if flush.is_some() || dirty.contains(conn::Effects::ROUTING) {
            self.flush_blocked = 0;
        }
        if dirty.contains(conn::Effects::ROUTING) {
            self.registry.reconcile(index, binding, &mut self.resets);
        }
        let registry = &self.registry;
        registry.sync_queue::<{ mux::NOTIFY_QUEUE }>(index, notify);
        registry.sync_queue::<{ mux::FLUSH_QUEUE }>(index, flush);
        registry.sync_queue::<{ mux::APPLICATION_QUEUE }>(index, app);
        if let Some((stream, datagram)) = input {
            let node = unsafe { registry.entries.get_unchecked(index.get()) };
            let ready = index.is_linked(&node.hooks[mux::APPLICATION_QUEUE]);
            registry.sync_queue::<{ mux::STREAM_QUEUE }>(index, Some(ready && stream));
            registry.sync_queue::<{ mux::DATAGRAM_QUEUE }>(index, Some(ready && datagram));
        }
        if let Some(update) = dirty.deadline() {
            self.deadlines
                .refresh(&mut self.registry, index, now, update, retry);
        }
        if dirty.contains(conn::Effects::EARLY_DATA_REJECTED) {
            let slot = unsafe { self.registry.slot_mut(index) };
            if !slot.conn.egress.lifecycle.state.is_closing() {
                slot.conn
                    .peer
                    .reconcile
                    .insert(conn::Effects::EARLY_DATA_REJECTED | conn::Effects::NOTIFY);
                self.registry
                    .sync_queue::<{ mux::NOTIFY_QUEUE }>(index, Some(true));
            }
        }
    }

    pub(crate) fn deadline(&self) -> Option<time::Instant> {
        self.deadlines.first().map(|(_, due)| due)
    }

    pub(crate) fn receive<H, I, P>(
        &mut self,
        binding: &mut router::Binding<'d, A, DOMAIN>,
        work: &mut conn::Workspace,
        index: links::Index,
        handle: id::Handle<A::Identity, DOMAIN>,
        mut handler: pin::Pin<&mut H>,
        local: Option<local::Key>,
        from: Peer,
        outer: usize,
        input: long::Datagram<I>,
        keep: P,
        now: time::Instant,
    ) -> Result<(), errors::Receive>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        for<'h, 'peer> pin::Pin<&'h mut H>:
            events::Sink<id::Handle<A::Identity, DOMAIN>, &'peer net::SocketAddr>,
        I: long::Buffer + buffer::raw::Store,
        for<'p> &'p mut I: long::raw::Sequence,
        P: ingress::Policy<I, B>,
        for<'p> P: ingress::Policy<<&'p mut I as long::raw::Sequence>::First, B>,
    {
        if let Ok(vn) = Negotiation::decode(input.as_ref()) {
            if let Some(token) = reset::Token::from_tail(input.as_ref())
                && matches!(self.detect(from, token, now), Reset::Accept)
            {
                return Ok(());
            }
            unsafe { self.registry.slot_mut(index) }.negotiate(vn);
            self.settle(binding, index, now, None);
            return Ok(());
        }
        let conn = &mut unsafe { self.registry.slot_mut(index) }.conn;
        let wire_len = input.as_ref().len();
        let peer = from.addr();
        let token = if !conn.egress.lifecycle.state.is_closing() && conn.path.ingress().is_new(from)
        {
            binding
                .issuer
                .challenge()
                .zip(binding.issuer.challenge())
                .map(|(next, previous)| [next, previous])
        } else {
            None
        };
        conn.path.address.begin(from, wire_len, outer, token);
        let (result, reset) = ingress::receive(
            conn,
            work,
            local,
            input,
            keep,
            now,
            &mut handler,
            handle,
            &peer,
            wire_len,
        );
        conn.path.end(&conn.control);
        self.settle(binding, index, now, None);
        if let Some(token) = reset
            && matches!(self.detect(from, token, now), Reset::Accept)
        {
            Ok(())
        } else {
            result.map_err(errors::Receive::Packet)
        }
    }

    pub(crate) fn reap_one<H>(
        &mut self,
        binding: &mut router::Binding<'d, A, DOMAIN>,
        mut handler: pin::Pin<&mut H>,
        now: time::Instant,
    ) -> Result<router::Step, errors::Transmit<A::Identity, DOMAIN>>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<A::Identity, DOMAIN>>,
    {
        let Some(index) = self.registry.pop::<{ mux::REAP_QUEUE }>() else {
            return Ok(router::Step::Idle);
        };
        let (slot, handle) = unsafe { self.registry.issued(index, binding.domain) };
        let token = if slot.conn.view().path().address.is_retry_due(now) {
            binding.issuer.challenge()
        } else {
            None
        };
        let result = slot.service(now, token);
        let closed = slot.conn.egress.lifecycle.state == conn::State::Closed;
        self.settle(binding, index, now, None);
        if closed {
            Identity::scope_mut(self, |brand, root| {
                root.retire(index, handle, handler.as_mut(), brand, now);
            });
        }
        result.map_err(|cause| errors::Transmit::new(handle, cause))?;
        Ok(router::Step::Driven)
    }
}

impl<'d, A, const DOMAIN: u8, B> Table<'d, A, (), DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN, Identity = id::Driver<'d>>,
    B: stream::Recv,
{
    pub(crate) fn datagram<P, K>(
        &mut self,
        binding: &mut router::Binding<'d, A, DOMAIN>,
        bridge: pin::Pin<&mut client::Bridge<'d, DOMAIN, P, K>>,
        now: time::Instant,
    ) -> Result<Option<(client::AttemptId, B)>, errors::Access>
    where
        P: protocol::Protocol<'d, Receive = B>,
        K: client::Backoff,
    {
        let Some((index, handle)) = self
            .registry
            .input::<{ mux::DATAGRAM_QUEUE }>(binding.domain)
        else {
            return Ok(None);
        };
        Identity::scope_mut(self, |brand, root| {
            let slot = unsafe { root.registry.slot_mut(index) };
            let result = slot.datagram(bridge, brand, handle);
            root.settle(binding, index, now, None);
            result
        })
    }

    pub(crate) fn pull_stream<P, K>(
        &mut self,
        binding: &mut router::Binding<'d, A, DOMAIN>,
        bridge: pin::Pin<&mut client::Bridge<'d, DOMAIN, P, K>>,
        now: time::Instant,
    ) -> Result<Option<(client::AttemptId, protocol::Stream<B>)>, errors::Access>
    where
        P: protocol::Protocol<'d, Receive = B>,
        K: client::Backoff,
    {
        let Some((index, handle)) = self.registry.input::<{ mux::STREAM_QUEUE }>(binding.domain)
        else {
            return Ok(None);
        };
        Identity::scope_mut(self, |brand, root| {
            let slot = unsafe { root.registry.slot_mut(index) };
            let result = slot.pull_stream(bridge, brand, handle);
            root.settle(binding, index, now, None);
            result
        })
    }
}

impl<'d, A, C, const DOMAIN: u8, B> From<&Table<'d, A, C, DOMAIN, B>> for Admission
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    fn from(table: &Table<'d, A, C, DOMAIN, B>) -> Self {
        if !table.registry.entries.state()[mux::FREE_QUEUE].is_empty() {
            Self::Available
        } else if table.registry.retained != 0 {
            Self::Retained
        } else {
            Self::Full
        }
    }
}
