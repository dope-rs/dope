mod registry;
mod slot;
mod timers;
mod tokens;

use crate::{
    client::{self, protocol},
    conn::{
        self, id,
        life::accept,
        machine::Reset,
        output::transmit::permit,
        wire::{
            ingress,
            path::{self, local, reset},
        },
    },
    errors,
    proto::path::Peer,
    runtime::mux::{self, auth, handler, router},
    stream::{self, release},
    wire::packet::{long, version::Negotiation},
};
use ingress::events;
use o3::{
    buffer,
    depot::{
        array::Index,
        capacity,
        queue::{indexed::fifo, links},
    },
};
use router::{ingress::Ingress, routing::issuer::Source as _};
use std::{net, pin, time};

pub(crate) use registry::{Admission, Registry};
use slot::Flags;
pub(crate) use slot::{Notification, Slot};
use timers::Timers;
use tokens::Tokens;

const GROUPS: usize = conn::MAX_ACTIVE_CONNECTION_IDS + 1;
type Row<'a, T> = fifo::Resident<'a, T, { mux::FREE_QUEUE }, { mux::QUEUE_PLANES }, GROUPS>;

pub(crate) struct Table<'d, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv> {
    pub(crate) registry: Registry<'d, A, C, DOMAIN, B>,
    resets: Tokens,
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
            registry: Registry::try_new(slots, binding)?,
            resets: Tokens::try_new(slots, &binding.issuer)?,
            flush_blocked: 0,
        })
    }

    pub(crate) fn accept<H>(
        open: router::Opening<'_, 'd, A, C, DOMAIN, B>,
        handler: pin::Pin<&mut H>,
        server: &A::Server,
        arrival: Ingress,
        config: auth::ServerConfig<'_>,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Receive>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
    {
        let (ids, peer, alias) = accept::Ids::admitted(arrival, open.local().0);
        let (conn, tls) = A::accept(server, ids, config).map_err(errors::Receive::Accept)?;
        Self::install(open, handler, conn, tls, peer, Some(alias)).map_err(|error| match error {
            errors::Connect::ApplicationRejected => errors::Receive::ApplicationRejected,
            error => errors::Receive::Accept(error),
        })
    }

    pub(crate) fn connect<H>(
        open: router::Opening<'_, 'd, A, C, DOMAIN, B>,
        handler: pin::Pin<&mut H>,
        conn: conn::Machine<'d, DOMAIN, B>,
        tls: Option<A::Session>,
        peer: Peer,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Connect>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
    {
        Self::install(open, handler, conn, tls, peer, None)
    }

    fn install<H>(
        open: router::Opening<'_, 'd, A, C, DOMAIN, B>,
        mut handler: pin::Pin<&mut H>,
        mut conn: conn::Machine<'d, DOMAIN, B>,
        tls: Option<A::Session>,
        peer: Peer,
        alias: Option<u64>,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Connect>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
    {
        let hash = open.local().1;
        let binding = &open.root.binding;
        let registry = &mut open.root.table.registry;
        conn.protocol.egress.lifecycle.deadline = match binding.opening_lifetime {
            Some(lifetime) => Some(
                conn::Timing::try_deadline(open.now, lifetime.get())
                    .map_err(|error| errors::Connect::Protocol(error.into()))?,
            ),
            None => None,
        };
        let active = conn.protocol.path.address.bind(peer);
        conn.protocol.egress.cc.bind_path(active);
        let Some(vacant) = registry.entries.reserve(open.front) else {
            unreachable!("front")
        };
        let index = vacant.index();
        let handle = binding.domain.handle(index.position(), vacant.epoch());
        conn.peer.reconcile.insert(conn::Effects::ROUTING);
        let app = match conn.scoped(handler.as_mut(), |access, handler| {
            H::create(handler.as_mut(), access, handle)
        }) {
            Ok(app) => app,
            Err(handler::Rejected) => {
                vacant.release();
                return Err(errors::Connect::ApplicationRejected);
            }
        };
        let mut row = vacant.insert(Slot {
            conn,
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
        row.replace(Index::at::<0>(), Some(hash));
        if let Some(alias) = alias {
            row.replace(
                Index::at::<{ conn::MAX_ACTIVE_CONNECTION_IDS }>(),
                Some(alias),
            );
        }
        registry.active += 1;
        open.root.table.flush_blocked = 0;
        open.root
            .table
            .settle(&mut open.root.binding, index, open.now, None);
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
        for<'p> &'p mut I: long::Sequence,
        P: ingress::Policy<I, B>,
    {
        let table = &mut root.table;
        let binding = &mut root.binding;
        let handle = observer.delivery.identity;
        let index = links::Index::from(handle.position());
        if let Ok(vn) = Negotiation::decode(input.as_ref()) {
            if let Some(token) = reset::Token::from_tail(input.as_ref())
                && matches!(table.detect(from, token, now), Reset::Accept)
            {
                return Ok(());
            }
            table.registry.slot_mut(index).negotiate(vn);
            table.settle(binding, index, now, None);
            return Ok(());
        }
        let slot = table.registry.slot_mut(index);
        let conn = &mut slot.conn;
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
        let (result, effect) = ingress::receive::<A, DOMAIN, B, _, I, P, _, _, E>(
            conn,
            &mut root.receive_workspace,
            (local, binding.keys),
            input,
            keep,
            now,
            observer,
        );
        conn.protocol.path.end(&conn.protocol.control);
        if let Some(ingress::Effect::Retry) = effect {
            root.outgoing.withdraw(handle.into());
        }
        table.settle(binding, index, now, None);
        if let Some(ingress::Effect::Reset(token)) = effect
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
        slot.notify(handler, handle, at);
        self.settle(binding, index, at.into(), None);
        router::Step::Driven
    }

    pub(crate) fn retire<H>(
        &mut self,
        index: links::Index,
        handle: id::Handle<A::Identity, DOMAIN>,
        mut handler: pin::Pin<&mut H>,
        now: time::Instant,
    ) where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<A::Identity, DOMAIN>>,
    {
        self.flush_blocked = 0;
        self.resets.clear(index);
        let mut row = self.registry.retiring(index);
        let slot = row.get_mut();
        let app = slot.take_app(handler.as_mut(), handle);
        let _tls = slot.tls.take();
        row.retire();
        if let Some(app) = app {
            slot::close::<B, _, _, DOMAIN>(handler, now, app, handle);
        }
    }

    pub(crate) fn detect(&mut self, from: Peer, token: reset::Token, now: time::Instant) -> Reset {
        let mut result = Reset::Ignore;
        for index in self.resets.matches(token) {
            let registry = &mut self.registry;
            let Some(mut row) = registry.entries.resident(index) else {
                unreachable!("token")
            };
            let slot = row.get_mut();
            match slot.conn.reset(Some(from), token) {
                Reset::Ignore => continue,
                Reset::Accept => slot.conn.peer.reconcile.insert(conn::Effects::LIFECYCLE),
            }
            registry.timers.refresh(
                &mut row,
                &mut registry.retained,
                now,
                conn::DeadlineMode::Exact,
                None,
            );
            result = Reset::Accept;
        }
        result
    }

    pub(crate) fn settle(
        &mut self,
        binding: &mut router::Binding<'d, A, DOMAIN>,
        index: links::Index,
        now: time::Instant,
        output: Option<bool>,
    ) {
        let registry = &mut self.registry;
        let Some(mut row) = registry.entries.resident(index) else {
            unreachable!("row")
        };
        let slot = row.get_mut();
        let conn = &mut slot.conn;
        let retry = permit::reconcile(conn, now);
        let state = conn.protocol.egress.lifecycle.state;
        if !state.is_opening() {
            slot.tls = None;
        }
        let dirty = conn.peer.reconcile.take();
        if dirty.is_empty() {
            return;
        }
        let closing = state.is_closing();
        let routing = dirty.contains(conn::Effects::ROUTING);
        let flush = dirty.contains(conn::Effects::OUTPUT);
        let app = if closing { Some(false) } else { dirty.ready() };
        let input = if app.is_some() || dirty.contains(conn::Effects::NOTIFY) {
            Some((
                !conn.streams.events.is_empty(),
                !conn.receive.datagrams.is_empty(),
            ))
        } else {
            None
        };
        if routing && let Some(active) = conn.protocol.path.ingress().peer() {
            slot.peer_addr = active;
        }
        let notify = if dirty.contains(conn::Effects::NOTIFY) {
            Some(if closing {
                slot.connection.is_some()
            } else {
                input.is_some_and(|(stream, datagram)| stream || datagram)
                    || (state.is_ready() && slot.flags.notification != Notification::Ready)
            })
        } else {
            None
        };
        let output = if output.is_none()
            && !closing
            && flush
            && routing
            && conn.protocol.path.local.is_dirty()
        {
            Some(permit::deadline(conn, now).is_some_and(|due| due <= now))
        } else {
            output
        };
        if flush || routing {
            self.flush_blocked = 0;
        }
        if routing {
            Registry::reconcile(
                &mut row,
                &registry.cids,
                registry.active,
                binding,
                &mut self.resets,
            );
        }
        if let Some(value) = notify {
            row.sync::<{ mux::NOTIFY_QUEUE }>(value);
        }
        if let Some(value) = app {
            row.sync::<{ mux::APPLICATION_QUEUE }>(value);
        }
        if let Some((stream, datagram)) = input {
            let ready = row.is_linked::<{ mux::APPLICATION_QUEUE }>();
            row.sync::<{ mux::STREAM_QUEUE }>(ready && stream);
            row.sync::<{ mux::DATAGRAM_QUEUE }>(ready && datagram);
        }
        let update = dirty.deadline();
        if flush || update.is_some() {
            let closed = state.is_closed();
            let queued = if closed {
                Some(false)
            } else if flush {
                output
            } else {
                Some(row.is_linked::<{ mux::FLUSH_QUEUE }>())
            };
            let due = match queued {
                Some(true) => None,
                Some(false) if closed || update.is_none() => None,
                _ => permit::deadline(&row.get().conn, now),
            };
            let ready = queued.unwrap_or_else(|| due.is_some_and(|at| at <= now));
            if flush {
                row.sync::<{ mux::FLUSH_QUEUE }>(ready);
            }
            if let Some(mode) = update {
                let egress = permit::earliest(if ready { None } else { due }, retry);
                registry
                    .timers
                    .refresh(&mut row, &mut registry.retained, now, mode, egress);
            }
        }
        if dirty.contains(conn::Effects::EARLY_DATA_REJECTED) && !closing {
            row.get_mut()
                .conn
                .peer
                .reconcile
                .insert(conn::Effects::EARLY_DATA_REJECTED | conn::Effects::NOTIFY);
            row.sync::<{ mux::NOTIFY_QUEUE }>(true);
        }
    }

    pub(crate) fn reap_one<H>(
        &mut self,
        binding: &mut router::Binding<'d, A, DOMAIN>,
        handler: pin::Pin<&mut H>,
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
        let result = slot.service(now, &mut binding.issuer);
        let closed = slot.conn.protocol.egress.lifecycle.state == conn::State::Closed;
        self.settle(binding, index, now, None);
        if closed {
            self.retire(index, handle, handler, now);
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
        let result = slot.datagram(bridge, handle);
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
        let result = slot.pull_stream(bridge, handle);
        self.settle(binding, index, now, None);
        result
    }
}
