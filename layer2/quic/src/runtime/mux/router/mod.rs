#![allow(unsafe_code)]
use crate::{
    conn::{
        self, id,
        life::{initial, options, tls::clients},
        output::transmit,
        scope,
        wire::{
            ingress,
            path::{local::routes, reset},
        },
    },
    errors,
    proto::{datagram::Size, path::Peer, recovery::pmtud},
    runtime::{self, mux, receive},
    security::{qkdf, relay::Ticket, secrets},
    stream, wire,
};
use conn::life::accept;
use dope::core::{
    driver::{
        self,
        life::finish::Finish,
        schedule::{app, clock},
    },
    io::{self, datagram},
};
use dope::manifold::network::datagram::packet::{Packet, Retainer};
use dope_sys::io::socket::route::selector;
use issuer::Source as _;
use long::{retry, sequence::Sequence};
use mux::{app::BATCH_QUANTUM, auth, handler, output};
use o3::{
    alloc,
    base::cell::region::Identity,
    buffer::{
        self,
        bytes::bounded::{self, Value},
        storage::{self, provided::Mutable},
        write::{Append, Sink as _},
    },
    depot::{self, capacity, heap, queue::links},
    mem::{self, quota},
};
use output::Flush;
use routing::{issuer, packets};
use runtime::routing::{LocalRoute as _, PeerRoute, Plain};
use std::{net, num::NonZero, ops, pin, time};
use stream::{release, retain};
use transmit::{batch, permit};
use wire::packet::{QUIC_V1, cid, long, version};

#[deny(unsafe_code)]
pub(crate) mod drive;
#[deny(unsafe_code)]
pub(crate) mod routing;

/// Exact failure to allocate the router's resident indices.
#[derive(Debug)]
pub enum Error {
    Entries {
        capacity: capacity::Limit<{ mux::MAX_CONNECTIONS }>,
        error: alloc::Error,
    },
    Cids {
        capacity: capacity::Limit<{ mux::MAX_CONNECTIONS }>,
        error: alloc::Error,
    },
    Reset {
        capacity: capacity::Limit<{ mux::MAX_CONNECTIONS }>,
        error: alloc::Error,
    },
    Deadlines(heap::Error<capacity::Limit<{ mux::MAX_CONNECTIONS }>>),
}

/// Endpoint identity, local route, and entropy auth fixed at construction.
pub(crate) struct Binding<'d, A: auth::Mode<'d, DOMAIN>, const DOMAIN: u8> {
    pub(crate) domain: id::Domain<A::Identity, DOMAIN>,
    pub(crate) route: A::LocalRoute,
    pub(crate) issuer: A::Random,
    pub(crate) opening_lifetime: Option<o3::base::time::Positive>,
}

impl<'d, A: auth::Mode<'d, DOMAIN>, const DOMAIN: u8> Binding<'d, A, DOMAIN> {
    pub(crate) fn packet_cap(&self, options: &options::Options, out: usize) -> Option<Size> {
        let overhead = self
            .route
            .prefix()
            .map_or(0, |prefix| usize::from(prefix.extent().get()));
        Size::new(options.packet_max().min(out.checked_sub(overhead)?) as u32)
    }
    pub(crate) fn next_cid<C, B: stream::Recv>(
        &mut self,
        table: &routes::Table<'d, A, C, DOMAIN, B>,
        excluded: Option<&[u8]>,
    ) -> Option<(cid::Id, u64)> {
        const CAPACITY: usize = conn::MAX_ACTIVE_CONNECTION_IDS + 1;
        const { assert!(mux::MAX_CONNECTIONS <= (usize::MAX - 2) / CAPACITY) };
        let mut left = table.active as usize * CAPACITY + 1 + usize::from(excluded.is_some());
        while left != 0 {
            left -= 1;
            let value = self.route.issue(self.issuer.entropy()?);
            if excluded.is_some_and(|excluded| value.as_slice() == excluded) {
                continue;
            }
            let hash = table.cid_hash.hash(value.as_slice());
            if table.find_cid(value.as_slice(), hash).is_none() {
                return Some((value, hash));
            }
        }
        None
    }
}

pub struct State<'d, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv> {
    pub(crate) binding: Binding<'d, A, DOMAIN>,
    pub(crate) table: routes::Table<'d, A, C, DOMAIN, B>,
    pub(crate) outgoing: output::Storage,
    flush_bytes: usize,
    drive: drive::State,
    pub(crate) receive_workspace: conn::Workspace,
    pub(in crate::runtime) lifecycle: mux::manage::State,
}

pub struct Set<'a, 'd, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv> {
    root: &'a mut State<'d, A, C, DOMAIN, B>,
    now: time::Instant,
}

pub struct Selected<'a, 'd, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv> {
    root: &'a mut State<'d, A, C, DOMAIN, B>,
    index: links::Index,
    now: time::Instant,
}

#[pin_project::pin_project(project = Projection)]
#[doc(hidden)]
pub struct Router<
    'd,
    H,
    const DOMAIN: u8 = 0,
    B: stream::Recv = Vec<u8>,
    A: auth::Mode<'d, DOMAIN> = auth::Owned<Plain, id::Driver<'d>>,
> where
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
{
    pub(crate) state: State<'d, A, H::Connection, DOMAIN, B>,
    pub(in crate::runtime) server: Option<A::Server>,
    pub(in crate::runtime) retry: Option<retry::Key>,
    #[pin]
    pub(crate) handler: H,
}

enum AddressProof {
    Unvalidated,
    Retry { odcid: cid::Id },
    NewToken,
}

impl<'d, A, C, const DOMAIN: u8, B> State<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    pub const fn domain(&self) -> id::Domain<A::Identity, DOMAIN> {
        self.binding.domain
    }

    pub fn with_conn<R>(
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
        now: time::Instant,
        op: impl for<'scope> FnOnce(Result<scope::Access<'scope, 'd, DOMAIN, B>, errors::Access>) -> R,
    ) -> R {
        let index = match self.select(handle) {
            Ok(index) => index,
            Err(error) => return op(Err(error)),
        };
        Identity::scope_mut(self, |brand, root| {
            let result = {
                let storage =
                    &mut unsafe { root.table.entries.get_unchecked_mut(index.get()) }.value;
                let slot: &mut routes::Slot<'d, C, DOMAIN, B, A::Session> =
                    unsafe { mem::raw::Storage::project_mut(storage) };
                op(Ok(scope::Access::new(&mut slot.conn, brand.reborrow())))
            };
            root.table.settle(&mut root.binding, index, now, None);
            result
        })
    }

    fn drive_one<H>(
        &mut self,
        mut handler: pin::Pin<&mut H>,
        at: <A::Identity as id::Temporal>::Observation,
    ) -> Result<Option<drive::Phase>, errors::Transmit<A::Identity, DOMAIN>>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        for<'h> pin::Pin<&'h mut H>: stream::release::Sink<id::Handle<A::Identity, DOMAIN>>,
    {
        let now = Into::<time::Instant>::into(at);
        let mut seen = 0;
        while seen != drive::PhaseGraph::SLOTS {
            seen += 1;
            let phase = self.drive.phase.take();
            let driven = match phase {
                drive::Phase::Notify => self.table.notify(&mut self.binding, handler.as_mut(), at),
                drive::Phase::Deadline => self.table.promote(now),
                drive::Phase::Reap => {
                    self.table
                        .reap_one(&mut self.binding, handler.as_mut(), now)?
                }
                drive::Phase::Flush if seen <= 2 && self.table.promote(now).is_driven() => {
                    drive::Step::Driven
                }
                drive::Phase::Flush
                    if seen == 1
                        && self
                            .table
                            .reap_one(&mut self.binding, handler.as_mut(), now)?
                            .is_driven() =>
                {
                    drive::Step::Driven
                }
                drive::Phase::Flush => 'flush: {
                    if !self.outgoing.can_flush(&self.table, self.flush_bytes) {
                        break 'flush drive::Step::Idle;
                    }
                    let blocked = if self.flush_bytes == self.outgoing.pending.bytes() {
                        self.table.flush_blocked
                    } else {
                        0
                    };
                    let queue = &self.table.queues[mux::FLUSH_QUEUE];
                    let Some(index) = queue.first() else {
                        break 'flush drive::Step::Idle;
                    };
                    // SAFETY: The unchanged queue retains this exact admitted front.
                    unsafe {
                        depot::raw::Hooks::<{ mux::FLUSH_QUEUE }>::chain_pop(
                            &self.table,
                            queue,
                            index,
                        )
                        .idle();
                    }
                    'group: {
                        if self.table.queues[mux::FLUSH_QUEUE].len() < 3
                            || self.outgoing.cache.gso.is_none()
                        {
                            break 'group;
                        }
                        let (limit, bytes, path, destination) = {
                            let storage =
                                &unsafe { self.table.entries.get_unchecked(index.get()) }.value;
                            let slot: &routes::Slot<'d, C, DOMAIN, B, A::Session> =
                                unsafe { mem::raw::Storage::project(storage) };
                            let Some(path) = slot.conn.view().gso() else {
                                break 'group;
                            };
                            if slot.flags.first_flush {
                                break 'group;
                            }
                            let limit =
                                NonZero::<usize>::from(NonZero::<u16>::from(slot.max_packet_bytes));
                            let Some(bytes) = permit::gso_len(&slot.conn, now, limit.get()) else {
                                break 'group;
                            };
                            (limit, bytes, path, slot.peer_addr)
                        };
                        let room = self
                            .outgoing
                            .gso_room(limit.saturating_add(destination.overhead()));
                        if room < 4 {
                            break 'group;
                        }
                        let take = room.min(conn::MAX_BATCH_PACKETS);
                        let mut picks = depot::array::copy::Vec::<
                            (links::Index, NonZero<u64>),
                            { conn::MAX_BATCH_PACKETS },
                        >::from_one((index, path));
                        let mut next = self.table.queues[mux::FLUSH_QUEUE].first();
                        for _ in 0..conn::MAX_BATCH_PACKETS * 2 - 1 {
                            let Some(index) = next else { break };
                            let node = unsafe { self.table.entries.get_unchecked(index.get()) };
                            next = node.hooks[mux::FLUSH_QUEUE].next_index();
                            let slot: &routes::Slot<'d, C, DOMAIN, B, A::Session> =
                                unsafe { mem::raw::Storage::project(&node.value) };
                            let Some(path) = slot.conn.view().gso() else {
                                continue;
                            };
                            if slot.flags.first_flush {
                                continue;
                            }
                            let candidate =
                                NonZero::<usize>::from(NonZero::<u16>::from(slot.max_packet_bytes));
                            let Some(encoded) = permit::gso_len(&slot.conn, now, candidate.get())
                            else {
                                continue;
                            };
                            if slot.peer_addr != destination
                                || candidate != limit
                                || encoded != bytes
                            {
                                continue;
                            }
                            let Some(pick) = picks.vacancy() else { break };
                            pick.insert((index, path));
                            if picks.len() == take {
                                break;
                            }
                        }
                        let picks = &*picks;
                        let len = picks.len();
                        if len < 4 {
                            break 'group;
                        }
                        let bytes = self
                            .outgoing
                            .bytes_capacity
                            .saturating_sub(self.outgoing.pending.bytes());
                        for &(index, _) in picks {
                            self.table
                                .sync_queue::<{ mux::FLUSH_QUEUE }>(index, Some(false));
                            let storage =
                                &mut unsafe { self.table.entries.get_unchecked_mut(index.get()) }
                                    .value;
                            let slot: &mut routes::Slot<'d, C, DOMAIN, B, A::Session> =
                                unsafe { mem::raw::Storage::project_mut(storage) };
                            slot.conn.mark(conn::Effects::TRANSMIT);
                        }
                        let result = {
                            let Self {
                                table,
                                binding,
                                outgoing,
                                ..
                            } = self;
                            let entries = &mut table.entries;
                            let mut buffer = Vec::new();
                            match outgoing.gso(
                                &mut buffer,
                                len,
                                bytes,
                                limit.get() + destination.overhead(),
                                len,
                            ) {
                                Err(error) => {
                                    let storage =
                                        &unsafe { entries.get_unchecked(index.get()) }.value;
                                    let handle = binding
                                        .domain
                                        .handle(index.position(), storage.metadata().get());
                                    Err((handle, error.into()))
                                }
                                Ok(None) => Ok(()),
                                Ok(Some(mut flight)) => {
                                    let result = 'emit: {
                                        for &(index, path) in picks {
                                            let storage = &mut unsafe {
                                                entries.get_unchecked_mut(index.get())
                                            }
                                            .value;
                                            let handle = binding
                                                .domain
                                                .handle(index.position(), storage.metadata().get());
                                            let slot: &mut routes::Slot<
                                                'd,
                                                C,
                                                DOMAIN,
                                                B,
                                                A::Session,
                                            > = unsafe { mem::raw::Storage::project_mut(storage) };
                                            let before = flight.batch.packets();
                                            let result = batch::fill(
                                                &mut slot.conn,
                                                &mut flight.batch,
                                                &slot.peer_addr,
                                                now,
                                                1,
                                                limit.get(),
                                                &mut [],
                                            );
                                            flight.committed(handle, path, before);
                                            if let Err(error) = result {
                                                break 'emit Err((handle, error));
                                            }
                                        }
                                        Ok(())
                                    };
                                    flight.finish(destination.addr());
                                    result
                                }
                            }
                        };
                        for &(index, _) in picks {
                            self.table.settle(&mut self.binding, index, now, None);
                        }
                        if let Err((handle, cause)) = result {
                            return Err(errors::Transmit::new(handle, cause));
                        }
                        break 'flush drive::Step::Driven;
                    }
                    let peers = self.table.queues[mux::FLUSH_QUEUE].len();
                    let (handle, round) = {
                        let Self {
                            table,
                            binding,
                            outgoing,
                            ..
                        } = self;
                        let entries = &mut table.entries;
                        let storage = &mut unsafe { entries.get_unchecked_mut(index.get()) }.value;
                        let handle = binding
                            .domain
                            .handle(index.position(), storage.metadata().get());
                        let slot: &mut routes::Slot<'d, C, DOMAIN, B, A::Session> =
                            unsafe { mem::raw::Storage::project_mut(storage) };
                        slot.conn.mark(conn::Effects::TRANSMIT);
                        (handle, outgoing.flush(slot, handle, peers, now))
                    };
                    let ready = match &round {
                        Ok(Flush::More | Flush::Backpressure) | Err(_) => true,
                        Ok(Flush::Idle | Flush::Waiting) => false,
                    };
                    self.table
                        .settle(&mut self.binding, index, now, Some(ready));
                    let round = round.map_err(|cause| errors::Transmit::new(handle, cause))?;
                    if matches!(round, Flush::Backpressure) {
                        let node = unsafe { self.table.entries.get_unchecked(index.get()) };
                        if index.is_linked(&node.hooks[mux::FLUSH_QUEUE]) {
                            self.flush_bytes = self.outgoing.pending.bytes();
                            self.table.flush_blocked = blocked + 1;
                        }
                    }
                    drive::Step::Driven
                }
            };
            if driven.is_driven() {
                return Ok(Some(phase));
            }
        }
        Ok(None)
    }

    pub(in crate::runtime) fn recv_input<H, I, P, S>(
        &mut self,
        mut handler: pin::Pin<&mut H>,
        server: Option<&A::Server>,
        retry: Option<&long::retry::Key>,
        from: net::SocketAddr,
        input: I,
        keep: P,
        now: time::Instant,
        epoch: crate::proto::epoch::Sample<S>,
    ) -> Result<(), errors::Receive>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        for<'h, 'peer> pin::Pin<&'h mut H>:
            ingress::events::Sink<id::Handle<A::Identity, DOMAIN>, &'peer net::SocketAddr>,
        I: long::Buffer + buffer::raw::Store,
        for<'p> &'p mut I: Sequence,
        P: ingress::Policy<I, B>,
        for<'p> P: ingress::Policy<<&'p mut I as Sequence>::First, B>,
        S: dope::runtime::civil::Source,
    {
        if self.lifecycle.shutting_down {
            return Ok(());
        }
        let outer_bytes = input.as_ref().len();
        let (from, input) = match self.binding.route.prefix() {
            None => (Peer::direct(from), input),
            Some(plan) => buffer::bytes::scope::Owner::with(input, |owner| {
                match plan
                    .try_parse(owner.view())
                    .map_err(errors::Receive::Framing)?
                {
                    selector::Frame::Direct => Ok((Peer::direct(from), owner.into_inner())),
                    selector::Frame::Prefixed { prefix, remaining } => {
                        let ticket = Ticket::try_from(prefix).map_err(errors::Receive::Relay)?;
                        Ok((Peer::relayed(from, ticket), owner.project(remaining)))
                    }
                }
            })?,
        };
        if server.is_some()
            && let Some(request) = version::Unsupported::decode(input.as_ref())
        {
            if self.receive_reset(server, from, input.as_ref(), now)? {
                return Ok(());
            }
            if long::is_initial_size(input.as_ref().len()) {
                let len = request.encoded_len();
                let wire_len = len + from.overhead();
                let Some(mut slot) = self.outgoing.reserve(1, wire_len) else {
                    return Ok(());
                };
                let mut out =
                    slot.try_buffer(wire_len)
                        .map_err(|error| errors::Receive::Allocation {
                            error,
                            requested: wire_len,
                        })?;
                if let Some(ticket) = from.ticket()
                    && let Err(error) = out.write_slice(ticket.as_bytes())
                {
                    slot.recycle(out);
                    return Err(errors::Receive::Allocation {
                        error,
                        requested: wire_len,
                    });
                }
                let packet = match request.encode(out, 0xc0) {
                    Ok(packet) => packet,
                    Err((packet, error)) => {
                        slot.recycle(packet);
                        return Err(errors::Receive::Allocation {
                            error,
                            requested: wire_len,
                        });
                    }
                };
                // Decoded CIDs and the admitted prefix bound this packet by 552 bytes.
                let packet = Value::from_raw(unsafe { bounded::raw::Input::new(packet) });
                slot.commit(output::Flight::plain(from.addr(), packet));
            }
            return Ok(());
        }
        let header = packets::Header::new(input.as_ref());
        let Some(bytes) = header.dcid::<A::LocalRoute>() else {
            self.receive_reset(server, from, input.as_ref(), now)?;
            return Ok(());
        };
        let hash = self.table.cid_hash.hash(bytes);
        if let Some((index, local)) = self.table.find_cid(bytes, hash) {
            let storage = &unsafe { self.table.entries.get_unchecked(index.get()) }.value;
            let handle = self
                .binding
                .domain
                .handle(index.position(), storage.metadata().get());
            return self.table.receive(
                &mut self.binding,
                &mut self.receive_workspace,
                index,
                handle,
                handler.as_mut(),
                local,
                from,
                outer_bytes,
                long::Datagram::protected(input),
                keep,
                now,
            );
        }
        if self.receive_reset(server, from, input.as_ref(), now)?
            || !packets::Header::new(input.as_ref()).is_initial()
        {
            return Ok(());
        }
        let Some(server) = server else { return Ok(()) };
        let init = match long::Admission::try_new(input) {
            Ok(packet) => packet,
            Err(_) => return Ok(()),
        };
        if init.dcid().len() < 8 || self.lifecycle.admission_closed {
            return Ok(());
        }
        Identity::scope(|scope| {
            let Some(index) = self.table.queues[mux::FREE_QUEUE].first() else {
                return Ok(());
            };
            let cfg = A::config(server).0;
            if init.datagram_len() > pmtud::MAX_PMTU as usize {
                return Err(errors::Receive::Packet(conn::Error::PacketCeiling));
            }
            let alias = (init.dcid().into_owned(), hash);
            let dcid = alias.0;
            let gate = if init.is_single() {
                let Some(admitted) = self.admit_address(
                    scope.reborrow(),
                    retry,
                    cfg,
                    from,
                    epoch,
                    init.dcid(),
                    init.scid(),
                    init.token(),
                    init.datagram_len(),
                )?
                else {
                    return Ok(());
                };
                ops::ControlFlow::Break(admitted)
            } else {
                ops::ControlFlow::Continue(epoch)
            };
            let keys = qkdf::Initial::try_new(dcid.as_ref())
                .and_then(qkdf::Pair::try_server)
                .map_err(|error| {
                    errors::Receive::Accept(errors::Connect::Protocol(error.into()))
                })?;
            let (init, failure) = init.decrypt(&keys.peer).map_err(errors::Receive::Packet)?;
            let (proof, seen) = match gate {
                ops::ControlFlow::Break(admitted) => admitted,
                ops::ControlFlow::Continue(epoch) => {
                    let Some(admitted) = self.admit_address(
                        scope.reborrow(),
                        retry,
                        cfg,
                        from,
                        epoch,
                        init.dcid(),
                        init.scid(),
                        init.token(),
                        init.datagram_len(),
                    )?
                    else {
                        return Ok(());
                    };
                    admitted
                }
            };
            let remote = init.scid().into_owned();
            let limit = self
                .binding
                .packet_cap(cfg, self.outgoing.bytes_capacity)
                .ok_or(errors::Receive::Packet(conn::Error::PacketCeiling))?;
            let input = init.into_inner();
            let local = self
                .binding
                .next_cid(&self.table, Some(dcid.as_slice()))
                .ok_or(errors::Receive::Packet(conn::Error::ConnectionIdLimit))?;
            let cid = local.0;
            let ids = match proof {
                AddressProof::Retry { odcid } => accept::Ids::retry(dcid, cid, remote, odcid, dcid),
                AddressProof::NewToken => accept::Ids::validated(dcid, cid, remote),
                AddressProof::Unvalidated => accept::Ids::initial(dcid, cid, remote),
            };
            let token = match cfg.security.retry_token_secret.as_ref() {
                Some(secret) => match seen.as_ref() {
                    Some(seen) => {
                        let expiry = seen
                            .expire(secrets::ADDRESS_TOKEN_TTL)
                            .map_err(errors::Receive::Expiry)?;
                        Some(secrets::Address(&secret.0).issue(&from, expiry))
                    }
                    None => None,
                },
                None => None,
            };
            let (conn, tls) =
                A::accept(server, ids.with_token(token), auth::ServerConfig(cfg, keys))
                    .map_err(errors::Receive::Accept)?;
            let handle = self
                .table
                .install(
                    &self.binding,
                    index,
                    handler.as_mut(),
                    scope.reborrow(),
                    conn,
                    tls,
                    from,
                    limit,
                    now,
                )
                .map_err(|error| match error {
                    errors::Connect::ApplicationRejected => errors::Receive::ApplicationRejected,
                    error => errors::Receive::Accept(error),
                })?;
            self.table.publish_cids(index, local, Some(alias));
            self.table.settle(&mut self.binding, index, now, None);
            self.table.receive(
                &mut self.binding,
                &mut self.receive_workspace,
                index,
                handle,
                handler.as_mut(),
                None,
                from,
                outer_bytes,
                input,
                keep,
                now,
            )?;
            match failure {
                Some(error) => Err(errors::Receive::Packet(error.into())),
                None => Ok(()),
            }
        })
    }

    fn receive_reset(
        &mut self,
        server: Option<&A::Server>,
        from: Peer,
        packet: &[u8],
        now: time::Instant,
    ) -> Result<bool, errors::Receive> {
        let trigger = packets::Header::new(packet);
        if let Some(token) = reset::Token::from_tail(packet) {
            let matched = self.table.detect(from, token, now);
            if matched {
                return Ok(true);
            }
        }
        if !trigger.is_short() {
            return Ok(false);
        }
        let Some(cfg) = server.map(A::config) else {
            return Ok(false);
        };
        let cfg = cfg.0;
        let Some(secret) = cfg.security.stateless_reset_secret.as_ref() else {
            return Ok(false);
        };
        let Some(dcid) = trigger.dcid::<A::LocalRoute>() else {
            return Ok(false);
        };
        if trigger.len() < 23 {
            return Ok(false);
        }
        let Some(amp) = trigger.len().checked_mul(3) else {
            return Ok(false);
        };
        let overhead = from.overhead();
        let limit = cfg
            .packet_max()
            .min(usize::from(from.max_udp_payload().get()) - overhead)
            .min(self.outgoing.bytes_capacity.saturating_sub(overhead))
            .min(amp);
        if limit < 22 {
            return Ok(false);
        }
        let len = NonZero::<usize>::MIN.saturating_add((trigger.len() - 1).min(limit) - 1);
        let prefix = NonZero::<usize>::MIN.saturating_add(len.get() - reset::Token::LEN - 1);
        let required = len.get() + overhead;
        let Some(mut slot) = self.outgoing.reserve(1, required) else {
            return Ok(false);
        };
        let reset = slot
            .try_buffer(required)
            .map_err(|error| errors::Receive::Allocation {
                error,
                requested: required,
            })?;
        let mut reset =
            match storage::NonEmpty::try_resize(reset, prefix.saturating_add(overhead), 0) {
                Ok(reset) => reset,
                Err(rejected) => {
                    let (reset, error) = rejected.into_parts();
                    slot.recycle(reset);
                    return Err(errors::Receive::Allocation {
                        error,
                        requested: required,
                    });
                }
            };
        if let Err(issuer::Exhausted::Exhausted) = self.binding.issuer.reset(&mut reset[overhead..])
        {
            slot.recycle(reset.into_storage());
            return Ok(false);
        }
        if let Some(ticket) = from.ticket() {
            reset[..overhead].copy_from_slice(ticket.as_bytes());
        }
        let first = &mut reset[overhead];
        *first = (*first & 0x3f) | 0x40;
        if let Err(error) = Append::from(&mut reset).write_slice(&secret.token_for(dcid)) {
            slot.recycle(reset.into_storage());
            return Err(errors::Receive::Allocation {
                error,
                requested: required,
            });
        }
        // SAFETY: this exact reset ends at len + overhead, bounded by the
        // original u16 UDP admission; the issuer only mutates its existing prefix.
        let reset = Value::from_raw(unsafe { bounded::raw::Input::new(reset) });
        slot.commit(output::Flight::plain(from.addr(), reset));
        Ok(false)
    }

    fn admit_address<'scope, S: dope::runtime::civil::Source>(
        &mut self,
        scope: Identity<'scope>,
        retry: Option<&long::retry::Key>,
        cfg: &options::Options,
        from: Peer,
        epoch: crate::proto::epoch::Sample<S>,
        dcid: cid::Ref<'_>,
        scid: cid::Ref<'_>,
        token: &[u8],
        datagram_len: usize,
    ) -> Result<
        Option<(AddressProof, Option<crate::proto::epoch::Observed<'scope>>)>,
        errors::Receive,
    > {
        let admitted = 'gate: {
            let Some(secret) = cfg.security.retry_token_secret.as_ref() else {
                if !token.is_empty() && token.len() != secrets::Address::WIRE_LEN {
                    return Ok(None);
                }
                if !cfg.security.require_address_validation {
                    break 'gate (AddressProof::Unvalidated, None);
                }
                return Ok(None);
            };
            let seen = epoch.observe(scope).map_err(errors::Receive::Civil)?;
            if let Some(odcid) = secret.validate(&from, token, dcid, &seen) {
                break 'gate (AddressProof::Retry { odcid }, Some(seen));
            }
            if secrets::Address(&secret.0).is_valid(&from, token, &seen) {
                break 'gate (AddressProof::NewToken, Some(seen));
            }
            if !token.is_empty() && token.len() != secrets::Address::WIRE_LEN {
                return Ok(None);
            }
            let Some(key) = retry else {
                break 'gate (AddressProof::Unvalidated, Some(seen));
            };
            let expiry = seen
                .expire(secrets::RETRY_TOKEN_TTL)
                .map_err(errors::Receive::Expiry)?;
            let Some((new_scid, _)) = self.binding.next_cid(&self.table, Some(dcid.into_slice()))
            else {
                return Ok(None);
            };
            let Some(amp) = datagram_len.checked_mul(3) else {
                return Ok(None);
            };
            let overhead = from.overhead();
            let Some(outer_amp) = datagram_len
                .checked_add(overhead)
                .and_then(|bytes| bytes.checked_mul(3))
            else {
                return Ok(None);
            };
            let limit = cfg.packet_max().min(amp);
            let len = retry::Suffix::prefix_len(scid, new_scid.as_ref_id())
                + secrets::Retry::encoded_len(dcid)
                + retry::INTEGRITY_TAG_LEN;
            let wire_len = len + overhead;
            if len > limit || wire_len > self.outgoing.bytes_capacity || wire_len > outer_amp {
                return Ok(None);
            }
            let prefix = 1 + dcid.len();
            let required = prefix + wire_len;
            let Some(mut slot) = self.outgoing.reserve(1, wire_len) else {
                return Ok(None);
            };
            let mut storage =
                slot.try_buffer(required)
                    .map_err(|error| errors::Receive::Allocation {
                        error,
                        requested: required,
                    })?;
            if from.is_relayed()
                && let Err(error) = storage.write_slice(&[0; Ticket::LEN])
            {
                slot.recycle(storage);
                return Err(errors::Receive::Allocation {
                    error,
                    requested: required,
                });
            }
            if let Err(error) = storage.write_slices([&[dcid.length().get()], dcid.into_slice()]) {
                slot.recycle(storage);
                return Err(errors::Receive::Allocation {
                    error,
                    requested: required,
                });
            }
            let mut storage =
                match retry::Suffix::encode_into(storage, QUIC_V1, scid, new_scid.as_ref_id(), &[])
                {
                    Ok(storage) => storage,
                    Err(rejected) => {
                        let (storage, error) = rejected.into_parts();
                        slot.recycle(storage);
                        return Err(errors::Receive::Allocation {
                            error,
                            requested: required,
                        });
                    }
                };
            if let Err(error) = secret.issue_into(
                &mut storage.append(),
                &from,
                dcid,
                new_scid.as_ref_id(),
                expiry,
            ) {
                slot.recycle(storage.into_storage());
                return Err(errors::Receive::Allocation {
                    error,
                    requested: required,
                });
            }
            let tag = match key.tag_from_aad(&storage.storage()[overhead..]) {
                Ok(tag) => tag,
                Err(error) => {
                    slot.recycle(storage.into_storage());
                    return Err(errors::Receive::Retry(error));
                }
            };
            if let Err(error) = storage.append().write_slice(&tag) {
                slot.recycle(storage.into_storage());
                return Err(errors::Receive::Allocation {
                    error,
                    requested: required,
                });
            }
            if let Some(ticket) = from.ticket()
                && let Err(error) = storage.try_prepend(ticket.as_bytes())
            {
                slot.recycle(storage.into_storage());
                return Err(errors::Receive::Allocation {
                    error,
                    requested: required,
                });
            }
            // The admitted packet and fixed relay prefix fit the native signed bound.
            let storage = Value::from_raw(unsafe { bounded::raw::Input::new(storage) });
            slot.commit(output::Flight::suffix(from.addr(), storage));
            return Ok(None);
        };
        Ok(Some(admitted))
    }

    pub(in crate::runtime) fn connect_in<'auth, H, Q>(
        &mut self,
        mut handler: pin::Pin<&mut H>,
        scope: Identity<'_>,
        ceiling: usize,
        peer: net::SocketAddr,
        quota: Q,
        options: options::Options,
        dcid: cid::Id,
        now: time::Instant,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Connect>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        Q: auth::Admission<A::Session, Authority = &'auth clients::Authority>,
    {
        if !PeerRoute::matches(Plain, &dcid) {
            return Err(errors::Connect::InvalidConfig);
        }
        if self.lifecycle.shutting_down {
            return Err(errors::Preflight::Closed.into());
        }
        let index = self.table.queues[mux::FREE_QUEUE]
            .first()
            .ok_or(errors::Preflight::Capacity)?;
        let limit = self
            .binding
            .packet_cap(&options, ceiling)
            .ok_or(errors::Preflight::InvalidConfig)?;
        let local = self
            .binding
            .next_cid(&self.table, None)
            .ok_or(errors::Preflight::IdentifierSpaceExhausted)?;
        let (auth, tls) = quota.reserve()?;
        let auth = auth.try_clone()?;
        let conn = initial::Client::new(dcid, local.0, options)
            .try_direct::<DOMAIN, B, 1>(auth, Plain, None)?;
        let handle = self.table.install(
            &self.binding,
            index,
            handler.as_mut(),
            scope.reborrow(),
            conn,
            tls,
            peer.into(),
            limit,
            now,
        )?;
        self.table.publish_cids(index, local, None);
        self.table.settle(&mut self.binding, index, now, None);
        Ok(handle)
    }

    pub(crate) fn route_in<'auth, H, R, Q>(
        &mut self,
        mut handler: pin::Pin<&mut H>,
        scope: Identity<'_>,
        ceiling: usize,
        peer: net::SocketAddr,
        quota: Q,
        options: options::Options,
        route: R,
        now: time::Instant,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Connect>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        R: PeerRoute,
        Q: auth::Admission<A::Session, Authority = &'auth clients::Authority>,
    {
        if self.lifecycle.shutting_down {
            return Err(errors::Preflight::Closed.into());
        }
        let index = self.table.queues[mux::FREE_QUEUE]
            .first()
            .ok_or(errors::Preflight::Capacity)?;
        let limit = self
            .binding
            .packet_cap(&options, ceiling)
            .ok_or(errors::Preflight::InvalidConfig)?;
        let local = self
            .binding
            .next_cid(&self.table, None)
            .ok_or(errors::Preflight::IdentifierSpaceExhausted)?;
        let dcid = self
            .binding
            .issuer
            .initial(route)
            .ok_or(errors::Preflight::IdentifierSpaceExhausted)?;
        let (auth, tls) = quota.reserve()?;
        let auth = auth.try_clone()?;
        let conn = initial::Client::new(dcid, local.0, options)
            .try_direct::<DOMAIN, B, 1>(auth, route, None)?;
        let handle = self.table.install(
            &self.binding,
            index,
            handler.as_mut(),
            scope.reborrow(),
            conn,
            tls,
            peer.into(),
            limit,
            now,
        )?;
        self.table.publish_cids(index, local, None);
        self.table.settle(&mut self.binding, index, now, None);
        Ok(handle)
    }

    pub(crate) fn reconnect_in<H, R, Q>(
        &mut self,
        mut handler: pin::Pin<&mut H>,
        scope: Identity<'_>,
        ceiling: usize,
        quota: Q,
        options: options::Options,
        again: conn::life::Reconnect,
        route: R,
        now: time::Instant,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Reconnect>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        R: PeerRoute,
        Q: auth::Admission<A::Session>,
    {
        if !quota.matches(again.auth()) {
            return Err(errors::Reconnect::retained(
                errors::Preflight::AuthorityMismatch,
                again,
            ));
        }
        if !again.matches_path(route) {
            return Err(errors::Reconnect::retained(
                errors::Preflight::InvalidConfig,
                again,
            ));
        }
        let tls = match quota.reserve() {
            Ok((_, tls)) => tls,
            Err(error) => return Err(errors::Reconnect::retained(error, again)),
        };
        if self.lifecycle.shutting_down {
            return Err(errors::Reconnect::retained(
                errors::Preflight::Closed,
                again,
            ));
        }
        let Some(index) = self.table.queues[mux::FREE_QUEUE].first() else {
            return Err(errors::Reconnect::retained(
                errors::Preflight::Capacity,
                again,
            ));
        };
        let Some(limit) = self.binding.packet_cap(&options, ceiling) else {
            return Err(errors::Reconnect::retained(
                errors::Preflight::InvalidConfig,
                again,
            ));
        };
        let Some(local) = self.binding.next_cid(&self.table, None) else {
            return Err(errors::Reconnect::retained(
                errors::Preflight::IdentifierSpaceExhausted,
                again,
            ));
        };
        let Some(dcid) = self.binding.issuer.initial(route) else {
            return Err(errors::Reconnect::retained(
                errors::Preflight::IdentifierSpaceExhausted,
                again,
            ));
        };
        let peer = again.peer();
        let (token, auth) = again.into_parts();
        let conn = initial::Client::new(dcid, local.0, options)
            .try_direct::<DOMAIN, B, 1>(auth, route, Some(token))
            .map_err(errors::Reconnect::consumed)?;
        let handle = self
            .table
            .install(
                &self.binding,
                index,
                handler.as_mut(),
                scope.reborrow(),
                conn,
                tls,
                peer.into(),
                limit,
                now,
            )
            .map_err(errors::Reconnect::consumed)?;
        self.table.publish_cids(index, local, None);
        self.table.settle(&mut self.binding, index, now, None);
        Ok(handle)
    }

    pub(crate) fn try_datagram(
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
        data: Vec<u8>,
        now: time::Instant,
    ) -> Result<(), errors::SendFailure<Vec<u8>>> {
        let index = match self.select(handle) {
            Ok(index) => index,
            Err(errors::Access::Closed | errors::Access::InvalidHandle) => {
                return Err(errors::SendFailure::Closed(data));
            }
        };
        let result = {
            let storage = &mut unsafe { self.table.entries.get_unchecked_mut(index.get()) }.value;
            let slot: &mut routes::Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { mem::raw::Storage::project_mut(storage) };
            slot.conn.queue_datagram(data)
        };
        self.table.settle(&mut self.binding, index, now, None);
        result
    }

    pub(crate) fn try_close(
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
        now: time::Instant,
    ) -> Result<(), errors::Access> {
        let index = self.select(handle)?;
        {
            let storage = &mut unsafe { self.table.entries.get_unchecked_mut(index.get()) }.value;
            let slot: &mut routes::Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { mem::raw::Storage::project_mut(storage) };
            if slot
                .conn
                .queue_close(conn::life::status::phase::Close::LocalApplication {
                    error_code: errors::Code::ZERO,
                    reason: Vec::new(),
                })
            {
                slot.conn.mark(conn::Effects::LIFECYCLE);
            }
        }
        self.table.settle(&mut self.binding, index, now, None);
        Ok(())
    }

    pub(crate) fn inspect(
        &self,
        handle: conn::id::Handle<A::Identity, DOMAIN>,
    ) -> Option<(&C, conn::life::status::View<'_, 'd, DOMAIN, B>)> {
        if !handle.belongs_to(self.binding.domain) {
            return None;
        }
        let storage = &self.table.entries.get(handle.index() as usize)?.value;
        if !storage.metadata().matches(handle.generation()) {
            return None;
        }
        let slot = storage.get()?;
        Some((slot.connection.as_ref()?, slot.conn.view()))
    }

    pub(crate) fn select(
        &self,
        handle: id::Handle<A::Identity, DOMAIN>,
    ) -> Result<links::Index, errors::Access> {
        if self.lifecycle.shutting_down {
            return Err(errors::Access::Closed);
        }
        if !handle.belongs_to(self.binding.domain) {
            return Err(errors::Access::InvalidHandle);
        }
        let raw = handle.index() as usize;
        if raw >= self.table.records.capacity().root().get() {
            return Err(errors::Access::InvalidHandle);
        }
        let storage = &unsafe { self.table.entries.get_unchecked(raw) }.value;
        if !storage.metadata().matches(handle.generation()) {
            return Err(errors::Access::InvalidHandle);
        }
        let slot = storage.get().ok_or(errors::Access::InvalidHandle)?;
        if slot.conn.view().is_closing() {
            return Err(errors::Access::Closed);
        }
        Ok(unsafe { <links::Index as depot::raw::Compact>::from_raw(raw as u32) })
    }

    pub(crate) fn admission(&self) -> routes::Admission {
        if self.lifecycle.shutting_down {
            routes::Admission::Full
        } else {
            routes::Admission::from(&self.table)
        }
    }

    pub(crate) fn maintain_rotation(
        &mut self,
        schedule: &mut crate::proto::cid::Schedule,
        now: time::Instant,
    ) -> usize {
        let Some(deadline) = schedule.deadline else {
            return 0;
        };
        if now < deadline {
            return 0;
        }
        let capacity = self.table.records.capacity().root().get();
        let start = usize::from(schedule.cursor);
        if self.table.active == 0 || start >= capacity {
            schedule.cursor = 0;
            schedule.deadline =
                now.checked_add(time::Duration::from_nanos(schedule.interval_ns.get()));
            return 0;
        }
        let end = start
            .saturating_add(usize::from(schedule.scan_budget.get()))
            .min(capacity);
        let mut started = 0;
        for raw in start..end {
            let queued = {
                let storage = &mut unsafe { self.table.entries.get_unchecked_mut(raw) }.value;
                let Some(slot) = storage.get_mut() else {
                    continue;
                };
                slot.rotate()
            };
            let index = unsafe { <links::Index as depot::raw::Compact>::from_raw(raw as u32) };
            self.table.settle(&mut self.binding, index, now, None);
            started += usize::from(queued);
        }
        if end == capacity {
            schedule.cursor = 0;
            schedule.deadline =
                now.checked_add(time::Duration::from_nanos(schedule.interval_ns.get()));
        } else {
            schedule.cursor = schedule.cursor.wrapping_add(schedule.scan_budget.get());
            schedule.deadline = Some(now);
        }
        started
    }
}
impl<'d, A, C, const DOMAIN: u8, B> State<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<
            'd,
            DOMAIN,
            Identity = id::Driver<'d>,
            Random = <id::Driver<'d> as issuer::Binding>::Authority,
        >,
    B: stream::Recv,
{
    pub(in crate::runtime) fn try_new(
        limits: mux::builder::Plan,
        driver: &mut driver::Local<'d>,
        route: A::LocalRoute,
        server: Option<&A::Server>,
    ) -> Result<(Self, Option<retry::Key>), mux::builder::Failure> {
        use mux::builder::Failure;
        let slots = limits.conns();
        let packets = capacity::Count::new(limits.queue.count().get());
        let bytes = limits.bytes();
        let domain = id::Domain::for_driver(driver).ok_or(Failure::Connection(
            errors::Connect::IdentifierSpaceExhausted,
        ))?;
        let issuer = issuer::Issuer::for_driver(driver)
            .map_err(errors::Connect::RandomSpaceExhausted)
            .map_err(Failure::Connection)?;
        let binding: Binding<'d, A, DOMAIN> = Binding {
            domain,
            route,
            issuer,
            opening_lifetime: limits.opening_lifetime,
        };
        let table = routes::Table::try_from((slots, &binding)).map_err(Failure::Storage)?;
        let retry = match server.map(A::config) {
            Some(config)
                if config.0.security.require_address_validation
                    && config.0.security.retry_token_secret.is_some() =>
            {
                Some(retry::Key::try_new().map_err(Failure::Retry)?)
            }
            _ => None,
        };
        let mut state = Self {
            binding,
            table,
            outgoing: output::Storage::try_new(packets, bytes).map_err(|error| {
                Failure::Output {
                    packets,
                    bytes,
                    error,
                }
            })?,
            flush_bytes: 0,
            drive: drive::State::default(),
            receive_workspace: conn::Workspace::try_new().map_err(Failure::Workspace)?,
            lifecycle: mux::manage::State::default(),
        };
        for index in 0..slots.get() {
            // SAFETY: every fresh row is vacant and the admitted Limit excludes END.
            let index = unsafe { <links::Index as depot::raw::Compact>::from_raw(index as u32) };
            unsafe {
                <routes::Table<'d, A, C, DOMAIN, B> as depot::raw::Hooks<{ mux::FREE_QUEUE }>>::chain_push(
                    &state.table,
                    &state.table.queues[mux::FREE_QUEUE],
                    index,
                )
            };
        }
        state.outgoing.cache.gso = limits.gso;
        Ok((state, retry))
    }
}

impl<'a, 'd, A, C, const DOMAIN: u8, B> Set<'a, 'd, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    pub(crate) fn new(root: &'a mut State<'d, A, C, DOMAIN, B>, now: time::Instant) -> Self {
        Self { root, now }
    }

    pub fn has_ready(&self) -> bool {
        self.root.table.queues[mux::APPLICATION_QUEUE]
            .first()
            .is_some()
    }

    pub fn select_application(
        self,
        handle: id::Handle<A::Identity, DOMAIN>,
    ) -> Result<Selected<'a, 'd, A, C, DOMAIN, B>, errors::Access> {
        let index = self.root.select(handle)?;
        Ok(Selected {
            root: self.root,
            index,
            now: self.now,
        })
    }

    pub fn next<R>(
        mut self,
        op: impl for<'view> FnOnce(
            id::Handle<A::Identity, DOMAIN>,
            &'view mut C,
            scope::Access<'view, 'd, DOMAIN, B>,
        ) -> R,
    ) -> Option<R> {
        let index = self.root.table.queues[mux::APPLICATION_QUEUE].first()?;
        let handle = {
            let storage = &unsafe { self.root.table.entries.get_unchecked(index.get()) }.value;
            let slot: &routes::Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { mem::raw::Storage::project(storage) };
            if slot.conn.view().is_closing() {
                return None;
            }
            self.root
                .binding
                .domain
                .handle(index.position(), storage.metadata().get())
        };
        Some(Identity::scope_mut(&mut self, |brand, set| {
            // SAFETY: Brand admission preserves the exclusive application-head selection.
            unsafe {
                depot::raw::Hooks::<{ mux::APPLICATION_QUEUE }>::chain_pop(
                    &set.root.table,
                    &set.root.table.queues[mux::APPLICATION_QUEUE],
                    index,
                )
                .idle();
            }
            set.root
                .table
                .sync_queue::<{ mux::STREAM_QUEUE }>(index, Some(false));
            set.root
                .table
                .sync_queue::<{ mux::DATAGRAM_QUEUE }>(index, Some(false));
            let result = {
                let storage =
                    &mut unsafe { set.root.table.entries.get_unchecked_mut(index.get()) }.value;
                let slot: &mut routes::Slot<'d, C, DOMAIN, B, A::Session> =
                    unsafe { mem::raw::Storage::project_mut(storage) };
                let routes::Slot {
                    conn, connection, ..
                } = slot;
                // A ready, nonclosing installed row retains its application value.
                let app = unsafe { &mut *connection.as_mut_slice().as_mut_ptr() };
                op(handle, app, scope::Access::new(conn, brand.reborrow()))
            };
            set.root
                .table
                .settle(&mut set.root.binding, index, set.now, None);
            result
        }))
    }
}

impl<'d, A, C, const DOMAIN: u8, B> Selected<'_, 'd, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    pub fn run<R>(
        mut self,
        op: impl for<'view> FnOnce(&'view mut C, scope::Access<'view, 'd, DOMAIN, B>) -> R,
    ) -> R {
        Identity::scope_mut(&mut self, |brand, selected| {
            let result = {
                let storage = &mut unsafe {
                    selected
                        .root
                        .table
                        .entries
                        .get_unchecked_mut(selected.index.get())
                }
                .value;
                let slot: &mut routes::Slot<'d, C, DOMAIN, B, A::Session> =
                    unsafe { mem::raw::Storage::project_mut(storage) };
                let routes::Slot {
                    conn, connection, ..
                } = slot;
                // Successful installation owns Some(C); only closing or retirement can take it.
                let app = unsafe { &mut *connection.as_mut_slice().as_mut_ptr() };
                op(app, scope::Access::new(conn, brand.reborrow()))
            };
            selected.root.table.settle(
                &mut selected.root.binding,
                selected.index,
                selected.now,
                None,
            );
            result
        })
    }
}

impl<
    'd,
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    const DOMAIN: u8,
    B: stream::Recv,
> Router<'d, H, DOMAIN, B, A>
{
    pub(in crate::runtime) fn opened(self: pin::Pin<&mut Self>) {
        if H::ENDPOINT {
            let endpoint = self.as_ref().state.binding.domain;
            H::opened(self.handler_mut(), endpoint);
        }
    }

    pub(in crate::runtime) fn finalized(
        self: pin::Pin<&mut Self>,
        receive: Option<datagram::Residency>,
    ) {
        if H::ENDPOINT {
            let endpoint = self.as_ref().state.binding.domain;
            H::finalized(self.handler_mut(), endpoint, receive);
        }
    }

    pub fn active_conns(&self) -> usize {
        self.state.table.active as usize
    }

    pub fn seal(self: pin::Pin<&mut Self>) {
        self.project().state.lifecycle.admission_closed = true;
    }

    pub fn is_sealed(&self) -> bool {
        self.state.lifecycle.admission_closed
    }

    pub fn sole(&self) -> Option<id::Handle<A::Identity, DOMAIN>> {
        if self.state.table.active != 1 {
            return None;
        }
        for (raw, node) in self.state.table.entries.iter().enumerate() {
            if node.value.get().is_some() {
                let index = unsafe { <links::Index as depot::raw::Compact>::from_raw(raw as u32) };
                return Some(
                    self.state
                        .binding
                        .domain
                        .handle(index.position(), node.value.metadata().get()),
                );
            }
        }
        None
    }

    pub fn handler(&self) -> &H {
        &self.handler
    }

    pub fn handler_mut(self: pin::Pin<&mut Self>) -> pin::Pin<&mut H> {
        self.project().handler
    }

    pub(crate) fn is_done(&self) -> bool {
        self.state.lifecycle.shutting_down
            && self.state.lifecycle.cursor == self.state.table.records.capacity().root().get()
            && self.state.outgoing.pending.is_empty()
            && self.state.outgoing.cache.recycled.is_empty()
            && self.state.outgoing.cache.gso.is_none()
    }

    pub(in crate::runtime) fn transport(
        self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        work: app::Work<'_, 'd>,
    ) -> quota::Admission<bool>
    where
        A: auth::Mode<'d, DOMAIN, Identity = id::Driver<'d>>,
        for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<id::Driver<'d>, DOMAIN>>,
    {
        if !self.as_ref().schedule(now.into_raw()).is_break() {
            return quota::Admission::Empty;
        }
        let Some(_permit) = work.permit() else {
            return quota::Admission::Exhausted;
        };
        let mut turn = self.project();
        match turn.state.drive_one(turn.handler.as_mut(), now) {
            Ok(None) => return quota::Admission::Item(false),
            Ok(Some(drive::Phase::Notify)) => {
                for _ in 1..usize::from(BATCH_QUANTUM.get()) {
                    if turn.state.table.queues[mux::NOTIFY_QUEUE].is_empty() {
                        break;
                    }
                    let Some(_permit) = work.permit() else {
                        break;
                    };
                    turn.state
                        .table
                        .notify(&mut turn.state.binding, turn.handler.as_mut(), now);
                }
            }
            Ok(Some(_)) => {}
            Err(error) => {
                let handle = *error.connection();
                H::transmit(turn.handler.as_mut(), error);
                'remove: {
                    let domain = turn.state.binding.domain;
                    let state = &mut turn.state.table;
                    if !handle.belongs_to(domain) {
                        break 'remove;
                    }
                    let raw = handle.index() as usize;
                    if raw >= state.records.capacity().root().get() {
                        break 'remove;
                    }
                    let storage = &unsafe { state.entries.get_unchecked(raw) }.value;
                    if !storage.metadata().matches(handle.generation()) || storage.get().is_none() {
                        break 'remove;
                    }
                    let index =
                        unsafe { <links::Index as depot::raw::Compact>::from_raw(raw as u32) };
                    Identity::scope_mut(state, |brand, state| {
                        state.retire(index, handle, turn.handler.as_mut(), brand, now.into_raw());
                    });
                }
            }
        }
        work.defer();
        quota::Admission::Item(false)
    }

    pub(in crate::runtime) fn drive_output(
        mut self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
    ) -> Result<(), errors::Transmit<id::Driver<'d>, DOMAIN>>
    where
        A: auth::Mode<'d, DOMAIN, Identity = id::Driver<'d>>,
        for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<id::Driver<'d>, DOMAIN>>,
    {
        let mut this = self.as_mut().project();
        for _ in 0..256 {
            if this.state.drive_one(this.handler.as_mut(), now)?.is_none() {
                break;
            }
        }
        Ok(())
    }

    /// Stops at runnable work, retaining its exact deadline for observations.
    pub(crate) fn schedule(
        &self,
        now: time::Instant,
    ) -> ops::ControlFlow<time::Instant, Option<time::Instant>> {
        let state = &self.state.table;
        if !state.queues[mux::NOTIFY_QUEUE].is_empty()
            || !state.queues[mux::REAP_QUEUE].is_empty()
            || self.state.outgoing.can_flush(state, self.state.flush_bytes)
        {
            return ops::ControlFlow::Break(now);
        }
        let Some(at) = state.deadline() else {
            return ops::ControlFlow::Continue(None);
        };
        if at <= now {
            ops::ControlFlow::Break(at)
        } else {
            ops::ControlFlow::Continue(Some(at))
        }
    }
}

impl<
    'd,
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    const DOMAIN: u8,
    B: stream::Recv,
> Router<'d, H, DOMAIN, B, A>
where
    for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<A::Identity, DOMAIN>>,
{
    pub(in crate::runtime) fn shutdown(self: pin::Pin<&mut Self>) {
        self.project().state.lifecycle.shutting_down = true;
    }

    pub(in crate::runtime) fn retire(self: pin::Pin<&mut Self>, now: time::Instant) -> drive::Step {
        let mut this = self.project();
        let entries = this.state.table.records.capacity().root().get();
        let index = this.state.lifecycle.cursor;
        if index < entries {
            this.state.lifecycle.cursor += 1;
            'row: {
                let raw = index;
                let domain = this.state.binding.domain;
                let table = &mut this.state.table;
                let storage = &unsafe { table.entries.get_unchecked(raw) }.value;
                if storage.get().is_none() {
                    break 'row;
                }
                let index = unsafe { <links::Index as depot::raw::Compact>::from_raw(raw as u32) };
                let handle = domain.handle(index.position(), storage.metadata().get());
                Identity::scope_mut(table, |brand, state| {
                    state.retire(index, handle, this.handler.as_mut(), brand, now);
                });
            }
            return drive::Step::Driven;
        }
        let outgoing = &mut this.state.outgoing;
        if outgoing.pending.next().is_some() {
            return drive::Step::Driven;
        }
        if outgoing.cache.recycled.pop().is_some() {
            return drive::Step::Driven;
        }
        if outgoing.cache.gso.take().is_some() {
            drive::Step::Driven
        } else {
            drive::Step::Idle
        }
    }

    pub(in crate::runtime) fn finish(
        mut self: pin::Pin<&mut Self>,
        proof: &Finish<'_, 'd, impl io::Report>,
    ) where
        A: auth::Mode<'d, DOMAIN, Identity = id::Driver<'d>>,
    {
        self.as_mut().shutdown();
        let now = proof.clock().now().into();
        while self.as_mut().retire(now).is_driven() {}
    }
}

impl<'d, A, H, const DOMAIN: u8, B> Router<'d, H, DOMAIN, B, A>
where
    A: auth::Mode<'d, DOMAIN, Identity = id::Driver<'d>>,
    H: handler::Handler<'d, DOMAIN, B, id::Driver<'d>>,
    B: receive::Input<'d>,
    for<'h, 'peer> pin::Pin<&'h mut H>:
        ingress::events::Sink<id::Handle<id::Driver<'d>, DOMAIN>, &'peer net::SocketAddr>,
{
    pub(in crate::runtime) fn receive<
        'turn,
        T: Mutable<'d, Account: retain::Retain<'d>> + buffer::raw::Store,
    >(
        mut self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        from: net::SocketAddr,
        input: Packet<'turn, 'd, T>,
        keep: Retainer<'d>,
    ) {
        let len = input.len();
        let result = B::recv(self.as_mut(), from, input, keep, now.into_raw());
        let mut handler = self.handler_mut();
        if H::INGRESS {
            H::ingress(handler.as_mut(), from, len, now);
        }
        if let Err(error) = result {
            H::packet_error(handler, from, error, len);
        }
    }
}
