mod slot;

use crate::{
    client::{self, protocol},
    conn::{
        self, id,
        machine::Reset,
        output::transmit::permit,
        scope,
        wire::{
            ingress,
            path::{
                self,
                local::{self, routes},
                reset,
            },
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
    depot::{self, capacity, queue::links},
    mem,
};
use router::routing::issuer::Source as _;
use std::{net, pin, time};

use slot::Flags;
pub(crate) use slot::{Notification, Slot};

/// Capacity pressure qualified by resident transports that can release it.
pub(crate) enum Admission {
    Available,
    Retained,
    Full,
}

pub(crate) struct Table<'d, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv> {
    pub(crate) registry: routes::raw::Registry<'d, A, C, DOMAIN, B>,
    resets: routes::raw::Tokens,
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
            registry: routes::raw::Registry::try_new(slots, binding)?,
            resets: routes::raw::Tokens::try_new(slots, &binding.issuer)?,
            flush_blocked: 0,
        })
    }

    pub(crate) fn install<H>(
        open: router::Opening<'_, 'd, A, C, DOMAIN, B>,
        mut handler: pin::Pin<&mut H>,
        brand: Identity<'_>,
        mut conn: conn::Machine<'d, DOMAIN, B>,
        tls: Option<A::Session>,
        peer: Peer,
        alias: Option<(cid::Id, u64)>,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Connect>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
    {
        let index = open.index;
        let binding = &open.root.binding;
        let registry = &mut open.root.table.registry;
        conn.protocol.egress.lifecycle.deadline = match binding.opening_lifetime {
            Some(lifetime) => Some(
                conn::Timing::try_deadline(open.now, lifetime.get())
                    .map_err(|error| errors::Connect::Protocol(error.into()))?,
            ),
            None => None,
        };
        conn.protocol.path.address.bind(peer);
        let free = &registry.entries.state()[mux::FREE_QUEUE];
        unsafe { depot::raw::Hooks::<{ mux::FREE_QUEUE }>::chain_pop(registry, free, index) }
            .idle();
        let storage = &mut unsafe { registry.entries.get_unchecked_mut(index.get()) }.value;
        let handle = binding
            .domain
            .handle(index.position(), storage.metadata_mut().issue());
        conn.peer.reconcile.insert(conn::Effects::ROUTING);
        let app = match H::create(
            handler.as_mut(),
            scope::Access::new(&mut conn, brand.reborrow()),
            handle,
        ) {
            Ok(app) => app,
            Err(handler::Rejected) => {
                registry.release_row(index);
                return Err(errors::Connect::ApplicationRejected);
            }
        };
        // SAFETY: FREE admission retained this None value while metadata and the new connection were used.
        unsafe { storage.vacancy() }.insert(Slot {
            conn,
            alias: mem::raw::Storage::new(()),
            tls,
            connection: Some(app),
            peer_addr: peer,
            max_packet_bytes: open.limit,
            flags: Flags {
                notification: Notification::Pending,
                first_flush: true,
                stream_first: false,
            },
        });
        open.activate(alias);
        Ok(handle)
    }

    pub(crate) fn receive<'peer, E, I, P>(
        root: &mut router::State<'d, A, C, DOMAIN, B>,
        now: time::Instant,
        observer: events::Datagram<'_, id::Handle<A::Identity, DOMAIN>, &'peer net::SocketAddr, E>,
        local: Option<local::Key>,
        (from, outer): (Peer, usize),
        input: long::Datagram<I>,
        keep: P,
    ) -> Result<(), errors::Receive>
    where
        E: events::Sink<id::Handle<A::Identity, DOMAIN>, &'peer net::SocketAddr>,
        I: long::Buffer + buffer::raw::Store,
        for<'p> &'p mut I: long::raw::Sequence,
        P: ingress::Policy<I, B>,
    {
        let table = &mut root.table;
        let binding = &mut root.binding;
        let index = links::Index::from(observer.delivery.identity.position());
        if let Ok(vn) = Negotiation::decode(input.as_ref()) {
            if let Some(token) = reset::Token::from_tail(input.as_ref())
                && matches!(table.detect(from, token, now), Reset::Accept)
            {
                return Ok(());
            }
            unsafe { table.registry.slot_mut(index) }.negotiate(vn);
            table.settle(binding, index, now, None);
            return Ok(());
        }
        let conn = &mut unsafe { table.registry.slot_mut(index) }.conn;
        let token = if !conn.protocol.egress.lifecycle.state.is_closing()
            && conn.protocol.path.ingress().is_new(from)
        {
            binding
                .issuer
                .challenge()
                .zip(binding.issuer.challenge())
                .map(|(next, previous)| [next, previous])
        } else {
            None
        };
        conn.protocol
            .path
            .address
            .begin(from, observer.wire_len, outer, token);
        let (result, reset) = ingress::receive(
            conn,
            &mut root.receive_workspace,
            local,
            input,
            keep,
            now,
            observer,
        );
        conn.protocol.path.end(&conn.protocol.control);
        table.settle(binding, index, now, None);
        if let Some(token) = reset
            && matches!(table.detect(from, token, now), Reset::Accept)
        {
            Ok(())
        } else {
            result.map_err(|error| match error {
                conn::Error::Path(path::Error::Policy { active }) => errors::Receive::Migration {
                    active: errors::ReportedPeer::new(active),
                    source: errors::ReportedPeer::new(from),
                },
                error => errors::Receive::Packet(error),
            })
        }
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
        let Some((index, handle, slot)) =
            self.registry.pop::<{ mux::NOTIFY_QUEUE }>(binding.domain)
        else {
            return router::Step::Idle;
        };
        Identity::scope_mut(slot, |brand, slot| slot.notify(handler, brand, handle, at));
        self.settle(binding, index, at.into(), None);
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
        // SAFETY: this live retiring row is covered by the associated reset index.
        unsafe { self.resets.clear(index) };
        let mut occupied = unsafe { self.registry.retire(index) };
        let slot = occupied.get_mut();
        let app = slot.take_app(handler.as_mut(), brand.reborrow(), handle);
        let _tls = slot.tls.take();
        occupied.clear();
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
            // SAFETY: the matching token retains this initialized row through reset processing.
            let row = unsafe { depot::raw::Proof::new((&mut self.registry, index)) };
            routes::raw::Timers::refresh(row, now, conn::DeadlineMode::Exact, None);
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
            if conn.protocol.egress.lifecycle.state != conn::State::Handshaking {
                slot.tls = None;
            }
            let dirty = conn.peer.reconcile.take();
            if dirty.is_empty() {
                return;
            }
            let closing = conn.protocol.egress.lifecycle.state.is_closing();
            let app = if closing { Some(false) } else { dirty.ready() };
            let input = if app.is_some() || dirty.contains(conn::Effects::NOTIFY) {
                Some((
                    !conn.streams.events.is_empty(),
                    !conn.receive.datagrams.is_empty(),
                ))
            } else {
                None
            };
            if dirty.contains(conn::Effects::ROUTING)
                && let Some(active) = conn.protocol.path.ingress().peer()
            {
                slot.peer_addr = active;
            }
            let notify = if dirty.contains(conn::Effects::NOTIFY) {
                Some(if closing {
                    slot.connection.is_some()
                } else {
                    input.is_some_and(|(stream, datagram)| stream || datagram)
                        || (conn.protocol.egress.lifecycle.state == conn::State::Established
                            && slot.flags.notification != Notification::Ready)
                })
            } else {
                None
            };
            let flush = if dirty.contains(conn::Effects::OUTPUT) {
                Some(
                    if conn.protocol.egress.lifecycle.state == conn::State::Closed {
                        false
                    } else if let Some(output) = output {
                        output
                    } else {
                        permit::deadline(conn, now).is_some_and(|deadline| deadline <= now)
                    },
                )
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
            // SAFETY: effect reconciliation retains this initialized row through the update.
            let row = unsafe { depot::raw::Proof::new((&mut self.registry, index)) };
            routes::raw::Timers::refresh(row, now, update, retry);
        }
        if dirty.contains(conn::Effects::EARLY_DATA_REJECTED) {
            let slot = unsafe { self.registry.slot_mut(index) };
            if !slot.conn.protocol.egress.lifecycle.state.is_closing() {
                slot.conn
                    .peer
                    .reconcile
                    .insert(conn::Effects::EARLY_DATA_REJECTED | conn::Effects::NOTIFY);
                self.registry
                    .sync_queue::<{ mux::NOTIFY_QUEUE }>(index, Some(true));
            }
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
        let Some((index, handle, slot)) = self.registry.pop::<{ mux::REAP_QUEUE }>(binding.domain)
        else {
            return Ok(router::Step::Idle);
        };
        let token = if slot.conn.view().path().address.is_retry_due(now) {
            binding.issuer.challenge()
        } else {
            None
        };
        let result = slot.service(now, token);
        let closed = slot.conn.protocol.egress.lifecycle.state == conn::State::Closed;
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
        let Some((index, handle, slot)) =
            self.registry.pop::<{ mux::DATAGRAM_QUEUE }>(binding.domain)
        else {
            return Ok(None);
        };
        let result = Identity::scope_mut(slot, |brand, slot| slot.datagram(bridge, brand, handle));
        self.settle(binding, index, now, None);
        result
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
        let Some((index, handle, slot)) =
            self.registry.pop::<{ mux::STREAM_QUEUE }>(binding.domain)
        else {
            return Ok(None);
        };
        let result =
            Identity::scope_mut(slot, |brand, slot| slot.pull_stream(bridge, brand, handle));
        self.settle(binding, index, now, None);
        result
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
