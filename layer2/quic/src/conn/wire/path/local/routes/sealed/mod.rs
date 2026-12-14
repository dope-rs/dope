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
        heap::keyed,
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
const CID_HASH_LANE: u64 = u64::from_be_bytes(*b"cidhash\0");
type Entries<T> = fifo::Issued<T, { mux::FREE_QUEUE }, { mux::QUEUE_PLANES }, GROUPS>;
type Row<'a, T> = fifo::Resident<'a, T, { mux::FREE_QUEUE }, { mux::QUEUE_PLANES }, GROUPS>;
type Popped<'a, I, const D: u8, S> = Option<(id::Handle<I, D>, Row<'a, S>)>;
type Selected<'a, S, R> = Result<(Row<'a, S>, &'a mut Registry, &'a mut R), errors::Access>;

pub(crate) struct Table<'d, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv> {
    pub(crate) entries: Entries<Slot<'d, C, DOMAIN, B, A::Session>>,
    pub(crate) registry: Registry,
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
        let timers = Timers {
            heap: keyed::Table::try_new(slots).map_err(router::Error::Deadlines)?,
        };
        Ok(Self {
            entries: fifo::Issued::try_grouped::<2, _>(slots).map_err(|cause| match cause {
                fifo::GroupError::Rows(error) => router::Error::Entries {
                    capacity: slots,
                    error,
                },
                fifo::GroupError::Heads(error) => router::Error::Cids {
                    capacity: slots,
                    error,
                },
            })?,
            registry: Registry {
                timers,
                cids: binding.issuer.hash_seed::<{ CID_HASH_LANE }>(),
                active: 0,
                retained: 0,
                resets: Tokens::try_new(slots, &binding.issuer)?,
                flush_blocked: 0,
            },
        })
    }

    pub(crate) fn pop<'a, const PLANE: usize>(
        entries: &'a mut Entries<Slot<'d, C, DOMAIN, B, A::Session>>,
        binding: &router::Binding<'d, A, DOMAIN>,
    ) -> Popped<'a, A::Identity, DOMAIN, Slot<'d, C, DOMAIN, B, A::Session>> {
        const {
            assert!(matches!(
                PLANE,
                mux::NOTIFY_QUEUE
                    | mux::REAP_QUEUE
                    | mux::STREAM_QUEUE
                    | mux::DATAGRAM_QUEUE
                    | mux::APPLICATION_QUEUE
            ))
        };
        let head = entries.head::<PLANE>()?;
        if matches!(
            PLANE,
            mux::STREAM_QUEUE | mux::DATAGRAM_QUEUE | mux::APPLICATION_QUEUE
        ) && head.get().conn.protocol.egress.lifecycle.state.is_closing()
        {
            return None;
        }
        let row = head.pop_resident();
        Some((
            binding.domain.handle(row.index().position(), row.epoch()),
            row,
        ))
    }

    pub(crate) fn promote(&mut self, now: time::Instant) -> router::Step {
        let Some(head) = self.registry.timers.heap.minimum() else {
            return router::Step::Idle;
        };
        if *head.priority() > now {
            return router::Step::Idle;
        }
        let (index, _) = head.remove();
        let Some(row) = self.entries.resident(index) else {
            unreachable!("timer")
        };
        row.sync::<{ mux::REAP_QUEUE }>(true);
        router::Step::Driven
    }

    pub(crate) fn select<'a>(
        root: &'a mut router::State<'d, A, C, DOMAIN, B>,
        handle: id::Handle<A::Identity, DOMAIN>,
    ) -> Selected<'a, Slot<'d, C, DOMAIN, B, A::Session>, router::Binding<'d, A, DOMAIN>> {
        let index = root.try_index(handle)?;
        let invalid = errors::Access::InvalidHandle;
        let row = root.table.entries.resident(index).ok_or(invalid)?;
        if row.epoch() != handle.generation() {
            return Err(invalid);
        }
        if row.get().conn.protocol.egress.lifecycle.state.is_closing() {
            return Err(errors::Access::Closed);
        }
        Ok((row, &mut root.table.registry, &mut root.binding))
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
        let binding = &mut open.root.binding;
        let table = &mut open.root.table;
        conn.protocol.egress.lifecycle.deadline = match binding.opening_lifetime {
            Some(lifetime) => Some(
                conn::Timing::try_deadline(open.now, lifetime.get())
                    .map_err(|error| errors::Connect::Protocol(error.into()))?,
            ),
            None => None,
        };
        let active = conn.protocol.path.address.bind(peer);
        conn.protocol.egress.cc.bind_path(active);
        let Some(vacant) = table.entries.reserve(open.front) else {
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
        table.registry.active += 1;
        table.registry.flush_blocked = 0;
        table.registry.settle(binding, &mut row, open.now, None);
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
        let version = Negotiation::decode(input.as_ref());
        if version.is_ok()
            && let Some(token) = reset::Token::from_tail(input.as_ref())
            && matches!(table.detect(from, token, now), Reset::Accept)
        {
            return Ok(());
        }
        let Some(mut row) = table.entries.resident(index) else {
            unreachable!("row")
        };
        if let Ok(vn) = version {
            row.get_mut().negotiate(vn);
            table.registry.settle(binding, &mut row, now, None);
            return Ok(());
        }
        let conn = &mut row.get_mut().conn;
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
        table.registry.settle(binding, &mut row, now, None);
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
        let Some((handle, mut row)) =
            Self::pop::<{ mux::NOTIFY_QUEUE }>(&mut self.entries, binding)
        else {
            return router::Step::Idle;
        };
        row.get_mut().notify(handler, handle, at);
        self.registry.settle(binding, &mut row, at.into(), None);
        router::Step::Driven
    }

    pub(crate) fn detect(&mut self, from: Peer, token: reset::Token, now: time::Instant) -> Reset {
        let mut result = Reset::Ignore;
        let registry = &mut self.registry;
        for index in registry.resets.matches(token) {
            let Some(mut row) = self.entries.resident(index) else {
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
        let Some((handle, mut row)) = Self::pop::<{ mux::REAP_QUEUE }>(&mut self.entries, binding)
        else {
            return Ok(router::Step::Idle);
        };
        let slot = row.get_mut();
        let result = slot.service(now, &mut binding.issuer);
        let closed = slot.conn.protocol.egress.lifecycle.state == conn::State::Closed;
        self.registry.settle(binding, &mut row, now, None);
        if closed {
            self.registry.retire(row, handle, handler, now);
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
        let Some((handle, mut row)) =
            Self::pop::<{ mux::DATAGRAM_QUEUE }>(&mut self.entries, binding)
        else {
            return Ok(None);
        };
        let result = row.get_mut().datagram(bridge, handle);
        self.registry.settle(binding, &mut row, now, None);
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
        let Some((handle, mut row)) =
            Self::pop::<{ mux::STREAM_QUEUE }>(&mut self.entries, binding)
        else {
            return Ok(None);
        };
        let result = row.get_mut().pull_stream(bridge, handle);
        self.registry.settle(binding, &mut row, now, None);
        result
    }
}
