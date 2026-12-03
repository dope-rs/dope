use crate::client::{self, protocol};
use crate::wire::stream::Initiator;
use crate::{
    conn::{
        self, id,
        output::transmit,
        scope,
        wire::{
            ingress,
            path::{
                self,
                local::{self, key},
                reset,
            },
        },
    },
    errors,
    proto::{datagram::Size, path::Peer},
    runtime::mux::{self, auth, handler, router},
    stream,
    wire::packet,
};
use conn::{life::status::schedule, machine::Reset, stream::BoundEvent};
use dope::runtime::random;
use ingress::events;
use o3::{
    alloc,
    base::cell::region::Identity,
    buffer,
    depot::{
        self, capacity, heap,
        queue::{
            indexed::{
                lanes::runtime::Fifo,
                planes::{self, groups},
            },
            links, tagged,
        },
    },
    mem,
};
use o3::{alloc::array, depot::array::Index};
use packet::{
    cid,
    long::{self, sequence::Sequence},
    version::Negotiation,
};
use router::drive;
use router::routing::issuer::Source as _;
use std::{
    mem::size_of,
    net,
    num::{self, NonZero},
    pin, time,
};
use stream::release;
use transmit::permit;

const CID_HASH_LANE: u64 = u64::from_be_bytes(*b"cidhash\0");
const RESET_HASH_LANE: u64 = u64::from_be_bytes(*b"rsthash\0");
#[derive(Clone, Copy)]
pub(super) struct Ordinal(u8);

impl Ordinal {
    pub(super) fn iter() -> impl Iterator<Item = Self> {
        (0..conn::MAX_ACTIVE_CONNECTION_IDS as u8).map(Self)
    }

    pub(super) const fn from_key(key: path::LocalCidKey) -> Self {
        Self(key.slot() as u8)
    }

    pub(super) const fn get(self) -> usize {
        self.0 as usize
    }

    pub(super) const fn bit(self) -> u8 {
        1 << self.0
    }

    pub(super) const fn key(self, epoch: u32) -> path::LocalCidKey {
        let raw = ((epoch as u64) << 32) | self.0 as u64;
        key::LocalCidKey(num::NonZero::<u64>::MIN.saturating_add(raw))
    }

    pub(crate) fn node(
        row: links::Index,
        ordinal: Index<{ conn::MAX_ACTIVE_CONNECTION_IDS + 1 }>,
    ) -> links::Index {
        const {
            assert!(mux::MAX_CONNECTIONS <= u16::MAX as usize + 1);
            assert!(conn::MAX_ACTIVE_CONNECTION_IDS < 16);
        }
        let value = ((row.get() << 4) | ordinal.index()) as u32;
        unsafe { <links::Index as depot::raw::Compact>::from_raw(value) }
    }

    fn pop(mask: &mut u8) -> Option<Self> {
        if *mask == 0 {
            return None;
        }
        let index = mask.trailing_zeros() as u8;
        *mask &= *mask - 1;
        Some(Self(index))
    }
}

// SAFETY: every constructor retains a local slot in 0..MAX_ACTIVE_CONNECTION_IDS.
// Packed keys preserve that slot independently of their generation; reconstruction
// accepts only a position in the same fixed domain.
unsafe impl depot::raw::BitIndex<{ conn::MAX_ACTIVE_CONNECTION_IDS }> for Ordinal {
    fn index(self) -> usize {
        self.0 as usize
    }

    unsafe fn from_index(index: usize) -> Self {
        Self(index as u8)
    }
}

const _: () = {
    assert!(conn::MAX_ACTIVE_CONNECTION_IDS <= u8::BITS as usize);
    assert!(size_of::<Ordinal>() == 1);
};

/// Capacity pressure qualified by resident transports that can release it.
pub(crate) enum Admission {
    Available,
    Retained,
    Full,
}

pub(crate) struct Table<'d, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv> {
    pub(crate) entries: array::raw::Block<
        planes::Node<
            mem::raw::Storage<Slot<'d, C, DOMAIN, B, A::Session>, Epoch>,
            { mux::QUEUE_PLANES },
        >,
        capacity::Limit<{ mux::MAX_CONNECTIONS }>,
        [links::raw::Chain<u32>; mux::QUEUE_PLANES],
    >,
    priority: alloc::raw::Block<
        heap::raw::Capacity<
            (links::Index, time::Instant),
            u32,
            (),
            capacity::Limit<{ mux::MAX_CONNECTIONS }>,
        >,
        u32,
    >,
    pub(crate) records: Fifo<
        reset::Token,
        groups::Rows<capacity::Limit<{ mux::MAX_CONNECTIONS }>, 2>,
        groups::Buckets<capacity::Limit<{ mux::MAX_CONNECTIONS }>, 4>,
        links::raw::List,
    >,
    pub(crate) cids: array::raw::Block<links::raw::List, usize, random::HashSeed>,
    pub(crate) reset_hash: random::HashSeed,
    pub(crate) active: u32,
    retained: u32,
    pub(crate) flush_blocked: usize,
}

pub(crate) struct Slot<'d, C, const DOMAIN: u8, B: stream::Recv, T> {
    pub(crate) conn: conn::Machine<'d, DOMAIN, B>,
    pub(crate) alias: mem::raw::Storage<local::Assigned>,
    pub(crate) tls: Option<T>,
    pub(crate) connection: Option<C>,
    pub(crate) peer_addr: Peer,
    pub(crate) max_packet_bytes: Size,
    pub(crate) flags: Flags,
}

pub(crate) struct Flags {
    pub(crate) notification: Notification,
    pub(crate) first_flush: bool,
    pub(crate) stream_first: bool,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Notification {
    Pending,
    Ready,
    Retained,
}

impl<'d, C, const DOMAIN: u8, B: stream::Recv, T> Slot<'d, C, DOMAIN, B, T> {
    pub(crate) fn rotate(&mut self) -> local::Rotation {
        let conn = &mut self.conn;
        if conn.egress.lifecycle.state == conn::State::Established
            && matches!(
                conn.path
                    .local
                    .rotate(&conn.control, &mut conn.egress.derived),
                local::Rotation::Queued
            )
        {
            conn.peer
                .reconcile
                .insert(conn::Effects::TRANSMIT | conn::Effects::ROUTING);
            local::Rotation::Queued
        } else {
            local::Rotation::Unavailable
        }
    }

    pub(crate) fn reject_gso(&mut self, path: NonZero<u64>) {
        if self.conn.path.gso == Some(path) {
            self.conn.path.gso = None;
        }
    }
}

#[derive(Default)]
pub(crate) struct Epoch {
    generation: u32,
    used: bool,
}

impl Epoch {
    pub(crate) const fn get(&self) -> u32 {
        self.generation
    }

    pub(crate) fn matches(&self, epoch: u32) -> bool {
        self.used && self.generation == epoch
    }

    pub(crate) fn next(&self) -> Option<u32> {
        if self.used {
            self.generation.checked_add(1)
        } else {
            Some(0)
        }
    }

    /// Consumes the next generation retained by the private FREE front.
    pub(crate) fn issue(&mut self) -> u32 {
        self.generation = self.generation.wrapping_add(u32::from(self.used));
        self.used = true;
        self.generation
    }
}

impl<'a, 'd, A, C, const DOMAIN: u8, B>
    TryFrom<(
        capacity::Limit<{ mux::MAX_CONNECTIONS }>,
        &'a router::Binding<'d, A, DOMAIN>,
    )> for Table<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    type Error = router::Error;

    fn try_from(
        (slots, binding): (
            capacity::Limit<{ mux::MAX_CONNECTIONS }>,
            &'a router::Binding<'d, A, DOMAIN>,
        ),
    ) -> Result<Self, Self::Error> {
        Ok(Self {
            priority: heap::raw::Capacity::<(links::Index, time::Instant), u32, (), _>::try_new(
                slots,
            )
            .and_then(|capacity| capacity.allocate())
            .map_err(router::Error::Deadlines)?,
            entries: array::raw::Block::try_new(
                slots,
                [const { links::raw::Chain::new() }; mux::QUEUE_PLANES],
            )
            .map_err(|error| router::Error::Entries {
                capacity: slots,
                error,
            })?
            .init(|index| {
                // SAFETY: the admitted Limit bounds this row and excludes END.
                let index =
                    unsafe { <links::Index as depot::raw::Compact>::from_raw(index as u32) };
                planes::Node::new(index, mem::raw::Storage::new(Epoch::default()))
            }),
            cids: array::raw::Block::try_new(
                (slots.get() * 2).next_power_of_two(),
                binding.issuer.hash_seed::<{ CID_HASH_LANE }>(),
            )
            .map_err(|error| router::Error::Cids {
                capacity: slots,
                error,
            })?
            .repeat_with(links::raw::List::new),
            reset_hash: binding.issuer.hash_seed::<{ RESET_HASH_LANE }>(),
            records: Fifo::try_new(tagged::Domain::bounded(
                groups::Rows::<_, 2>::new(slots),
                groups::Buckets::<_, 4>::new(slots),
            ))
            .map_err(|error| router::Error::Reset {
                capacity: slots,
                error,
            })?,
            active: 0,
            retained: 0,
            flush_blocked: 0,
        })
    }
}

impl<'d, A, C, const DOMAIN: u8, B> Table<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    pub(crate) fn notify<H>(
        &mut self,
        binding: &mut router::Binding<'d, A, DOMAIN>,
        mut handler: pin::Pin<&mut H>,
        at: <A::Identity as id::Temporal>::Observation,
    ) -> drive::Step
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<A::Identity, DOMAIN>>,
    {
        let queue = &self.entries.state()[mux::NOTIFY_QUEUE];
        let Some(index) = queue.first() else {
            return drive::Step::Idle;
        };
        // SAFETY: The unchanged queue retains this exact admitted front.
        unsafe {
            depot::raw::Hooks::<{ mux::NOTIFY_QUEUE }>::chain_pop(self, queue, index).idle();
        }
        Identity::scope_mut(self, |brand, root| {
            {
                // SAFETY: NOTIFY membership retains initialization until retirement unlinks the row.
                let storage = &mut unsafe { root.entries.get_unchecked_mut(index.get()) }.value;
                let handle = binding
                    .domain
                    .handle(index.position(), storage.metadata().get());
                let slot: &mut Slot<'d, C, DOMAIN, B, A::Session> =
                    unsafe { mem::raw::Storage::project_mut(storage) };
                let Slot {
                    conn,
                    connection: stored,
                    flags,
                    ..
                } = slot;
                if conn.is_closing() {
                    if let Some(mut app) = stored.take() {
                        if H::CLOSING {
                            H::closing(
                                handler.as_mut(),
                                &mut app,
                                scope::Access::new(&mut *conn, brand.reborrow()),
                                handle,
                            );
                        }
                        conn.cancel_application(&mut handler, handle);
                        H::close(
                            handler.as_mut(),
                            handler::Close::new(brand.reborrow(), at.into()),
                            app,
                            handle,
                        );
                    }
                } else {
                    // SAFETY: Only closing and retirement can take the installed application.
                    let app = unsafe { &mut *stored.as_mut_slice().as_mut_ptr() };
                    'dispatch: {
                        if conn
                            .peer
                            .reconcile
                            .contains(conn::Effects::EARLY_DATA_REJECTED)
                        {
                            conn.peer
                                .reconcile
                                .remove(conn::Effects::EARLY_DATA_REJECTED);
                            if H::EARLY_REJECTED {
                                H::early_rejected(handler.as_mut(), app, handle);
                            }
                            conn.peer.reconcile.insert(conn::Effects::NOTIFY);
                            break 'dispatch;
                        }
                        if conn.egress.lifecycle.state == conn::State::Established
                            && flags.notification != Notification::Ready
                        {
                            flags.notification = Notification::Ready;
                            if H::ESTABLISHED {
                                if H::DEFER_ESTABLISHED {
                                    flags.notification = Notification::Pending;
                                }
                                H::established(
                                    handler.as_mut(),
                                    app,
                                    scope::Access::new(&mut *conn, brand.reborrow()),
                                    handle,
                                    at,
                                );
                            }
                            if flags.notification == Notification::Ready {
                                conn.peer.reconcile.insert(conn::Effects::NOTIFY);
                            }
                            break 'dispatch;
                        }
                        if H::PULL_DATAGRAMS && H::PULL_STREAMS {
                            if !conn.receive.datagrams.is_empty() || !conn.streams.events.is_empty()
                            {
                                conn.peer.reconcile.set_ready(true);
                            }
                            break 'dispatch;
                        }
                        let ready = flags.notification == Notification::Ready;
                        let first = ready && flags.stream_first;
                        for stream in [first, !first] {
                            if stream {
                                if H::PULL_STREAMS {
                                    if !conn.streams.events.is_empty() {
                                        conn.peer.reconcile.set_ready(true);
                                    }
                                    continue;
                                }
                                let Some(event) = conn.streams.events.poll_mux() else {
                                    continue;
                                };
                                flags.stream_first = false;
                                let action = if H::STREAMS {
                                    let access = scope::Access::new(&mut *conn, brand.reborrow());
                                    let event = BoundEvent::new(
                                        access.brand(),
                                        event.event(),
                                        event.stream_key(),
                                    );
                                    if ready {
                                        H::stream(handler.as_mut(), app, access, handle, event, at)
                                    } else {
                                        H::early_stream(
                                            handler.as_mut(),
                                            app,
                                            access,
                                            handle,
                                            event,
                                            at,
                                        )
                                    }
                                } else {
                                    mux::Disposition::Accept
                                };
                                let accept = action == mux::Disposition::Accept;
                                conn.streams.finish_mux(accept);
                                if ready || accept {
                                    conn.peer.reconcile.insert(conn::Effects::NOTIFY);
                                    break 'dispatch;
                                }
                            } else {
                                if H::PULL_DATAGRAMS {
                                    if !conn.receive.datagrams.is_empty() {
                                        conn.peer.reconcile.set_ready(true);
                                    }
                                    continue;
                                }
                                let Some(data) = conn.receive.datagrams.pop_front() else {
                                    continue;
                                };
                                flags.stream_first = true;
                                if H::DATAGRAMS {
                                    H::datagram(
                                        handler.as_mut(),
                                        app,
                                        scope::Access::new(&mut *conn, brand.reborrow()),
                                        handle,
                                        data,
                                        at,
                                    );
                                } else {
                                    drop(data);
                                }
                                conn.peer.reconcile.insert(conn::Effects::NOTIFY);
                                break 'dispatch;
                            }
                        }
                    }
                }
            }
            root.settle(binding, index, at.into(), None);
            drive::Step::Driven
        })
    }

    pub(crate) fn promote(&mut self, now: time::Instant) -> drive::Step {
        if heap::raw::Source::len(&self.priority) == 0 {
            return drive::Step::Idle;
        }
        let (index, deadline) =
            *unsafe { self.priority.as_ref().get_unchecked(0).assume_init_ref() };
        if deadline > now {
            return drive::Step::Idle;
        }
        // SAFETY: The deadline prefix contains only initialized rows; retirement removes it before clear.
        unsafe { heap::raw::Source::remove(&mut self.priority, 0) };
        self.sync_queue::<{ mux::REAP_QUEUE }>(index, Some(true));
        drive::Step::Driven
    }

    pub(crate) fn sync_queue<const PLANE: usize>(&self, index: links::Index, next: Option<bool>) {
        const { assert!(PLANE < mux::QUEUE_PLANES) };
        let Some(next) = next else { return };
        // SAFETY: The private operation retains this physical row and this plane.
        let hook = &unsafe { self.entries.get_unchecked(index.get()) }.hooks[PLANE];
        let linked = index.is_linked(hook);
        if next && !linked {
            unsafe {
                <Self as depot::raw::Hooks<PLANE>>::chain_push(
                    self,
                    &self.entries.state()[PLANE],
                    index,
                )
            };
        } else if !next && linked {
            unsafe {
                <Self as depot::raw::Hooks<PLANE>>::chain_unlink(
                    self,
                    &self.entries.state()[PLANE],
                    index,
                )
            }
            .idle();
        }
    }

    pub(crate) fn refresh(
        &mut self,
        index: links::Index,
        now: time::Instant,
        update: conn::DeadlineMode,
        retry: Option<time::Instant>,
    ) {
        let closed = {
            let storage = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
            let slot: &Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { mem::raw::Storage::project(storage) };
            let retain =
                slot.conn.view().is_closing() && slot.flags.notification != Notification::Retained;
            let closed = slot.conn.view().is_closed();
            if retain && storage.metadata().next().is_some() {
                let slot: &mut Slot<'d, C, DOMAIN, B, A::Session> =
                    unsafe { mem::raw::Storage::project_mut(storage) };
                slot.flags.notification = Notification::Retained;
                self.retained += 1;
            }
            closed
        };
        self.sync_queue::<{ mux::REAP_QUEUE }>(index, Some(false));
        if closed {
            self.sync_queue::<{ mux::REAP_QUEUE }>(index, Some(true));
            let position = {
                let (_, _, slots) = self.priority.parts_mut();
                unsafe { *slots.get_unchecked(index.get()) }
            };
            if position != u32::MAX {
                unsafe { heap::raw::Source::remove(&mut self.priority, position as usize) };
            }
            return;
        }
        let due = {
            let node = unsafe { self.entries.get_unchecked(index.get()) };
            let flush = index.is_linked(&node.hooks[mux::FLUSH_QUEUE]);
            let slot: &Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { mem::raw::Storage::project(&node.value) };
            schedule::deadline_with_retry(&slot.conn, now, !flush, retry)
        };
        let position = {
            let (_, _, slots) = self.priority.parts_mut();
            unsafe { *slots.get_unchecked(index.get()) }
        };
        if position == u32::MAX {
            if let Some(due) = due {
                // SAFETY: An admitted absent row retains its spare heap and reverse-map position.
                unsafe { heap::raw::Source::append(&mut self.priority, (index, due)) };
            }
            return;
        }
        match (due, update) {
            (Some(due), update) => {
                let previous = unsafe {
                    self.priority
                        .as_ref()
                        .get_unchecked(position as usize)
                        .assume_init_ref()
                }
                .1;
                let changed = match update {
                    conn::DeadlineMode::Earlier => due < previous,
                    conn::DeadlineMode::Exact => due != previous,
                };
                if changed {
                    unsafe {
                        heap::raw::Source::replace::<true>(
                            &mut self.priority,
                            position as usize,
                            (index, due),
                        )
                    };
                }
            }
            (None, conn::DeadlineMode::Exact) => {
                unsafe { heap::raw::Source::remove(&mut self.priority, position as usize) };
            }
            _ => {}
        }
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
        {
            for ordinal in Index::<{ conn::MAX_ACTIVE_CONNECTION_IDS + 1 }>::iter() {
                let index = Ordinal::node(index, ordinal);
                let cell = unsafe { depot::raw::Project::project(&*self, index) };
                if let Some(value) = cell.get() {
                    unsafe { value.hook().unlink(self, index) };
                }
            }
        }
        Self::clear_resets(&mut self.records, index);
        let position = {
            let (_, _, slots) = self.priority.parts_mut();
            unsafe { *slots.get_unchecked(index.get()) }
        };
        if position != u32::MAX {
            unsafe { heap::raw::Source::remove(&mut self.priority, position as usize) };
        }
        self.sync_queue::<{ mux::NOTIFY_QUEUE }>(index, Some(false));
        self.sync_queue::<{ mux::FLUSH_QUEUE }>(index, Some(false));
        self.sync_queue::<{ mux::REAP_QUEUE }>(index, Some(false));
        self.sync_queue::<{ mux::APPLICATION_QUEUE }>(index, Some(false));
        self.sync_queue::<{ mux::STREAM_QUEUE }>(index, Some(false));
        self.sync_queue::<{ mux::DATAGRAM_QUEUE }>(index, Some(false));
        let (app, _tls) = {
            let storage = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
            let slot: &mut Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { mem::raw::Storage::project_mut(storage) };
            if slot.flags.notification == Notification::Retained {
                self.retained -= 1;
            }
            self.active -= 1;
            let mut app = slot.connection.take();
            if let Some(app) = app.as_mut() {
                if H::CLOSING {
                    H::closing(
                        handler.as_mut(),
                        app,
                        scope::Access::new(&mut slot.conn, brand.reborrow()),
                        handle,
                    );
                }
                slot.conn.cancel_application(&mut handler, handle);
            }
            (app, slot.tls.take())
        };
        let storage = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
        // SAFETY: Every initialized row authority has ended; topology was detached above.
        unsafe { mem::raw::Storage::occupy(storage) }.clear();
        if let Some(app) = app {
            H::close(
                handler.as_mut(),
                handler::Close::new(brand.reborrow(), now),
                app,
                handle,
            );
        }
        let storage = &unsafe { self.entries.get_unchecked(index.get()) }.value;
        if storage.metadata().next().is_some() {
            self.sync_queue::<{ mux::FREE_QUEUE }>(index, Some(true));
        }
    }

    pub(crate) fn install<H>(
        &mut self,
        binding: &router::Binding<'d, A, DOMAIN>,
        index: links::Index,
        mut handler: pin::Pin<&mut H>,
        brand: Identity<'_>,
        mut conn: conn::Machine<'d, DOMAIN, B>,
        tls: Option<A::Session>,
        peer: Peer,
        limit: Size,
        now: time::Instant,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Connect>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
    {
        conn.egress.lifecycle.deadline = match binding.opening_lifetime {
            Some(lifetime) => Some(
                conn::Timing::try_deadline(now, lifetime.get())
                    .map_err(|error| errors::Connect::Protocol(error.into()))?,
            ),
            None => None,
        };
        conn.path.address.bind(peer);
        unsafe {
            <Self as depot::raw::Hooks<{ mux::FREE_QUEUE }>>::chain_pop(
                &self,
                &self.entries.state()[mux::FREE_QUEUE],
                index,
            )
        }
        .idle();
        let epoch = unsafe { self.entries.get_unchecked_mut(index.get()) }
            .value
            .metadata_mut()
            .issue();
        let handle = binding.domain.handle(index.position(), epoch);
        conn.peer.reconcile.insert(conn::Effects::ROUTING);
        let app = match H::create(
            handler.as_mut(),
            scope::Access::new(&mut conn, brand.reborrow()),
            handle,
        ) {
            Ok(app) => app,
            Err(handler::Rejected) => {
                let storage = &unsafe { self.entries.get_unchecked(index.get()) }.value;
                if storage.metadata().next().is_some() {
                    self.sync_queue::<{ mux::FREE_QUEUE }>(index, Some(true));
                }
                return Err(errors::Connect::ApplicationRejected);
            }
        };
        let storage = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
        // SAFETY: FREE admission retained this None value while metadata and the new connection were used.
        unsafe { mem::raw::Storage::vacancy(storage) }.insert(Slot {
            conn,
            alias: mem::raw::Storage::new(()),
            tls,
            connection: Some(app),
            peer_addr: peer,
            max_packet_bytes: limit,
            flags: Flags {
                notification: Notification::Pending,
                first_flush: true,
                stream_first: false,
            },
        });
        Ok(handle)
    }

    pub(crate) fn detect(&mut self, from: Peer, token: reset::Token, now: time::Instant) -> Reset {
        let endpoint = self
            .records
            .endpoint(self.reset_hash.hash_bytes(token.as_slice()));
        let lane = (u32::MAX - endpoint.get()) as usize;
        let mut next = tagged::raw::Head::first(unsafe {
            depot::raw::TagStore::heads(&self.records).get_unchecked(lane)
        });
        let mut result = Reset::Ignore;
        while let Some(record) = next {
            let matches = {
                let node = unsafe { self.records.nodes().get_unchecked(record.get()) };
                next = unsafe { node.hook.next_in(endpoint) };
                unsafe { (&*node.value.get()).assume_init_ref() }.matches(token)
            };
            if !matches {
                continue;
            }
            // SAFETY: The linked record retains its initialized row until terminal unlink.
            let index = unsafe {
                <links::Index as depot::raw::Compact>::from_raw((record.get() / 2) as u32)
            };
            {
                let storage = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
                let slot: &mut Slot<'d, C, DOMAIN, B, A::Session> =
                    unsafe { mem::raw::Storage::project_mut(storage) };
                match slot.conn.reset(Some(from), token) {
                    Reset::Ignore => continue,
                    Reset::Accept => slot.conn.peer.reconcile.insert(conn::Effects::LIFECYCLE),
                }
            }
            self.refresh(index, now, conn::DeadlineMode::Exact, None);
            result = Reset::Accept;
        }
        result
    }

    pub(crate) fn find_cid(
        &self,
        bytes: &[u8],
        hash: u64,
    ) -> Option<(links::Index, Option<path::LocalCidKey>)> {
        let lane = hash as usize & (self.cids.len() - 1);
        let endpoint = unsafe { NonZero::new_unchecked(u32::MAX - lane as u32) };
        let mut next = tagged::raw::Head::first(unsafe { self.cids.get_unchecked(lane) });
        while let Some(index) = next {
            let assigned =
                unsafe { mem::raw::Storage::project(depot::raw::Project::project(&*self, index)) };
            if assigned.value().as_slice() == bytes {
                let row = unsafe {
                    <links::Index as depot::raw::Compact>::from_raw((index.get() >> 4) as u32)
                };
                return Some((row, assigned.local()));
            }
            next = unsafe { assigned.hook().next_in(endpoint) };
        }
        None
    }

    pub(crate) fn publish_cids(
        &mut self,
        row: links::Index,
        local: (cid::Id, u64),
        alias: Option<(cid::Id, u64)>,
    ) {
        self.active += 1;
        self.flush_blocked = 0;
        let index = Ordinal::node(row, Index::at::<0>());
        {
            let assigned = unsafe {
                mem::raw::Storage::project_mut(depot::raw::Project::project(&mut *self, index))
            };
            *assigned = local::Assigned::new(local.0, assigned.local(), index);
        }
        let endpoint = unsafe {
            NonZero::new_unchecked(u32::MAX - (local.1 as usize & (self.cids.len() - 1)) as u32)
        };
        let assigned =
            unsafe { mem::raw::Storage::project(depot::raw::Project::project(&*self, index)) };
        unsafe { assigned.hook().push::<true, _>(self, endpoint, index) };
        if let Some((value, hash)) = alias {
            let index = Ordinal::node(row, Index::at::<{ conn::MAX_ACTIVE_CONNECTION_IDS }>());
            unsafe { mem::raw::Storage::vacancy(depot::raw::Project::project(&mut *self, index)) }
                .insert(local::Assigned::new(value, None, index));
            let endpoint = unsafe {
                NonZero::new_unchecked(u32::MAX - (hash as usize & (self.cids.len() - 1)) as u32)
            };
            let assigned =
                unsafe { mem::raw::Storage::project(depot::raw::Project::project(&*self, index)) };
            unsafe { assigned.hook().push::<true, _>(self, endpoint, index) };
        }
    }

    pub(crate) fn clear_resets(
        records: &mut Fifo<
            reset::Token,
            groups::Rows<capacity::Limit<{ mux::MAX_CONNECTIONS }>, 2>,
            groups::Buckets<capacity::Limit<{ mux::MAX_CONNECTIONS }>, 4>,
            links::raw::List,
        >,
        row: links::Index,
    ) {
        for ordinal in 0..2 {
            let index = unsafe {
                <links::Index as depot::raw::Compact>::from_raw((row.get() * 2 + ordinal) as u32)
            };
            let node = unsafe { records.nodes().get_unchecked(index.get()) };
            if node.hook.is_linked(index) {
                unsafe {
                    node.hook.unlink(records, index);
                    (&mut *node.value.get()).assume_init_drop();
                }
            }
        }
    }

    pub(crate) fn settle(
        &mut self,
        binding: &mut router::Binding<'d, A, DOMAIN>,
        index: links::Index,
        now: time::Instant,
        output: Option<bool>,
    ) {
        let (dirty, notify, flush, app, retry, input) = {
            let storage = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
            let slot: &mut Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { mem::raw::Storage::project_mut(storage) };
            let conn = &mut slot.conn;
            let retry = permit::reconcile(conn, now);
            if conn.egress.lifecycle.state != conn::State::Handshaking {
                slot.tls = None;
            }
            let dirty = conn.peer.reconcile.take();
            if dirty.is_empty() {
                return;
            }
            let closing = conn.is_closing();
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
            let row = index;
            'routes: {
                {
                    let Self {
                        entries,
                        records,
                        reset_hash: seed,
                        ..
                    } = self;
                    let storage = &mut unsafe { entries.get_unchecked_mut(row.get()) }.value;
                    let slot: &mut Slot<'d, C, DOMAIN, B, A::Session> =
                        unsafe { mem::raw::Storage::project_mut(storage) };
                    let peer = &mut slot.conn.path.peer;
                    if peer.is_dirty() {
                        let mut current = [None; 2];
                        for token in peer.reset_tokens() {
                            if current.iter().flatten().any(|known| token.matches(*known)) {
                                continue;
                            }
                            if let Some(vacant) = current.iter_mut().find(|entry| entry.is_none()) {
                                *vacant = Some(token);
                            }
                        }
                        Self::clear_resets(records, row);
                        for (ordinal, token) in current.into_iter().enumerate() {
                            let Some(token) = token else { continue };
                            let endpoint = records.endpoint(seed.hash_bytes(token.as_slice()));
                            let index = unsafe {
                                <links::Index as depot::raw::Compact>::from_raw(
                                    (row.get() * 2 + ordinal) as u32,
                                )
                            };
                            let node = unsafe { records.nodes().get_unchecked(index.get()) };
                            unsafe {
                                (*node.value.get()).write(token);
                                node.hook.push::<true, _>(records, endpoint, index);
                            }
                        }
                        peer.sync_tokens();
                    }
                    if !slot.conn.path.local.is_dirty() {
                        break 'routes;
                    }
                }
                loop {
                    let local = {
                        let storage =
                            &mut unsafe { self.entries.get_unchecked_mut(row.get()) }.value;
                        let slot: &mut Slot<'d, C, DOMAIN, B, A::Session> =
                            unsafe { mem::raw::Storage::project_mut(storage) };
                        let state = &mut slot.conn.path.local;
                        let mut removed = None;
                        while let Some(index) = Ordinal::pop(&mut state.removals) {
                            let slot = unsafe { state.cids.slots.get_unchecked_mut(index.get()) };
                            if slot.cid.get().is_some() {
                                continue;
                            }
                            let key = index.key(slot.generation);
                            match slot.generation.checked_add(1) {
                                Some(next) => slot.generation = next,
                                None => state.cids.burned |= index.bit(),
                            }
                            removed = Some(key);
                            break;
                        }
                        removed
                    };
                    let Some(local) = local else { break };
                    'cid: {
                        let index = Ordinal::node(row, local.slot_index().widen());
                        {
                            let cell = unsafe { depot::raw::Project::project(&*self, index) };
                            let Some(value) = cell.get() else { break 'cid };
                            if value.local() != Some(local) {
                                break 'cid;
                            }
                            unsafe { value.hook().unlink(self, index) };
                        }
                        unsafe {
                            mem::raw::Storage::occupy(depot::raw::Project::project(
                                &mut *self, index,
                            ))
                        }
                        .clear();
                    }
                }
                {
                    let storage = &mut unsafe { self.entries.get_unchecked_mut(row.get()) }.value;
                    let slot: &mut Slot<'d, C, DOMAIN, B, A::Session> =
                        unsafe { mem::raw::Storage::project_mut(storage) };
                    let state = &mut slot.conn.path.local;
                    let Some(issue) = state.issuance.get_mut() else {
                        break 'routes;
                    };
                    state.cids.fill(issue, state.removals);
                }
                loop {
                    let (issued, local) = {
                        let storage =
                            &mut unsafe { self.entries.get_unchecked_mut(row.get()) }.value;
                        let slot: &mut Slot<'d, C, DOMAIN, B, A::Session> =
                            unsafe { mem::raw::Storage::project_mut(storage) };
                        let state = &mut slot.conn.path.local;
                        // SAFETY: The preceding admission remains valid; this operation never replaces issuance.
                        let issue: &mut local::Issuance =
                            unsafe { mem::raw::Storage::project_mut(&mut state.issuance) };
                        let Some(issued) = Ordinal::pop(&mut issue.issues) else {
                            break;
                        };
                        let slot = unsafe { state.cids.slots.get_unchecked_mut(issued.get()) };
                        if slot.cid.get().is_none() || slot.node.get().is_some() {
                            continue;
                        }
                        let key = issued.key(slot.generation);
                        (issued, key)
                    };
                    let Some((value, hash)) = binding.next_cid(self, None) else {
                        let storage =
                            &mut unsafe { self.entries.get_unchecked_mut(row.get()) }.value;
                        let slot: &mut Slot<'d, C, DOMAIN, B, A::Session> =
                            unsafe { mem::raw::Storage::project_mut(storage) };
                        let issue: &mut local::Issuance = unsafe {
                            mem::raw::Storage::project_mut(&mut slot.conn.path.local.issuance)
                        };
                        issue.issues |= issued.bit();
                        break;
                    };
                    let index = Ordinal::node(row, local.slot_index().widen());
                    unsafe {
                        mem::raw::Storage::vacancy(depot::raw::Project::project(&mut *self, index))
                    }
                    .insert(local::Assigned::new(value, Some(local), index));
                    let endpoint = unsafe {
                        NonZero::new_unchecked(
                            u32::MAX - (hash as usize & (self.cids.len() - 1)) as u32,
                        )
                    };
                    let assigned = unsafe {
                        mem::raw::Storage::project(depot::raw::Project::project(&*self, index))
                    };
                    unsafe { assigned.hook().push::<true, _>(self, endpoint, index) };
                    {
                        let storage =
                            &mut unsafe { self.entries.get_unchecked_mut(row.get()) }.value;
                        let slot: &mut Slot<'d, C, DOMAIN, B, A::Session> =
                            unsafe { mem::raw::Storage::project_mut(storage) };
                        let state = &mut slot.conn.path.local;
                        let slot = local.slot_index().get_mut(&mut state.cids.slots);
                        let cid: &mut local::LocalCid =
                            unsafe { mem::raw::Storage::project_mut(&mut slot.cid) };
                        let issue: &local::Issuance =
                            unsafe { mem::raw::Storage::project(&state.issuance) };
                        cid.reset_token = issue.secret.token_for(value.as_slice());
                    }
                }
            }
        }
        self.sync_queue::<{ mux::NOTIFY_QUEUE }>(index, notify);
        self.sync_queue::<{ mux::FLUSH_QUEUE }>(index, flush);
        self.sync_queue::<{ mux::APPLICATION_QUEUE }>(index, app);
        if let Some((stream, datagram)) = input {
            let node = unsafe { self.entries.get_unchecked(index.get()) };
            let ready = index.is_linked(&node.hooks[mux::APPLICATION_QUEUE]);
            self.sync_queue::<{ mux::STREAM_QUEUE }>(index, Some(ready && stream));
            self.sync_queue::<{ mux::DATAGRAM_QUEUE }>(index, Some(ready && datagram));
        }
        if let Some(update) = dirty.deadline() {
            self.refresh(index, now, update, retry);
        }
        if dirty.contains(conn::Effects::EARLY_DATA_REJECTED) {
            let storage = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
            let slot: &mut Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { mem::raw::Storage::project_mut(storage) };
            if !slot.conn.is_closing() {
                slot.conn
                    .peer
                    .reconcile
                    .insert(conn::Effects::EARLY_DATA_REJECTED | conn::Effects::NOTIFY);
                self.sync_queue::<{ mux::NOTIFY_QUEUE }>(index, Some(true));
            }
        }
    }

    pub(crate) fn deadline(&self) -> Option<time::Instant> {
        if heap::raw::Source::len(&self.priority) == 0 {
            return None;
        }
        Some(unsafe { self.priority.as_ref().get_unchecked(0).assume_init_ref() }.1)
    }

    pub(crate) fn receive<H, I, P>(
        &mut self,
        binding: &mut router::Binding<'d, A, DOMAIN>,
        work: &mut conn::Workspace,
        index: links::Index,
        handle: id::Handle<A::Identity, DOMAIN>,
        mut handler: pin::Pin<&mut H>,
        local: Option<path::LocalCidKey>,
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
        for<'p> &'p mut I: Sequence,
        P: ingress::Policy<I, B>,
        for<'p> P: ingress::Policy<<&'p mut I as Sequence>::First, B>,
    {
        if let Ok(vn) = Negotiation::decode(input.as_ref()) {
            if let Some(token) = reset::Token::from_tail(input.as_ref())
                && matches!(self.detect(from, token, now), Reset::Accept)
            {
                return Ok(());
            }
            {
                let storage = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
                let slot: &mut Slot<'d, C, DOMAIN, B, A::Session> =
                    unsafe { mem::raw::Storage::project_mut(storage) };
                let conn = &mut slot.conn;
                if matches!(conn.peer.local, Initiator::Client)
                    && conn.egress.lifecycle.state == conn::State::Handshaking
                    && conn.path.origin.peer_first_scid.is_none()
                    && !conn.control.probe.is_retry()
                    && vn.dcid().as_ref() == conn.path.local.cid().as_ref()
                    && vn.scid().as_ref() == conn.path.origin.original_dcid.as_slice()
                    && !vn.contains(packet::QUIC_V1)
                {
                    conn.close_now();
                    conn.peer.reconcile.insert(conn::Effects::LIFECYCLE);
                }
            }
            self.settle(binding, index, now, None);
            return Ok(());
        }
        let wire_len = input.as_ref().len();
        let peer = from.addr();
        let received = {
            let entries = &mut self.entries;
            let storage = &mut unsafe { entries.get_unchecked_mut(index.get()) }.value;
            let slot: &mut Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { mem::raw::Storage::project_mut(storage) };
            let conn = &mut slot.conn;
            let token = if !conn.is_closing() && conn.path.ingress().is_new(from) {
                binding
                    .issuer
                    .challenge()
                    .zip(binding.issuer.challenge())
                    .map(|(next, previous)| [next, previous])
            } else {
                None
            };
            conn.path.address.begin(from, wire_len, outer, token);
            let (result, reset) = conn.receive(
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
            (result.map_err(errors::Receive::Packet), reset)
        };
        self.settle(binding, index, now, None);
        let (result, reset) = received;
        if let Some(token) = reset
            && matches!(self.detect(from, token, now), Reset::Accept)
        {
            Ok(())
        } else {
            result
        }
    }

    pub(crate) fn reap_one<H>(
        &mut self,
        binding: &mut router::Binding<'d, A, DOMAIN>,
        mut handler: pin::Pin<&mut H>,
        now: time::Instant,
    ) -> Result<drive::Step, errors::Transmit<A::Identity, DOMAIN>>
    where
        H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>,
        for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<A::Identity, DOMAIN>>,
    {
        let queue = &self.entries.state()[mux::REAP_QUEUE];
        let Some(index) = queue.first() else {
            return Ok(drive::Step::Idle);
        };
        // SAFETY: The unchanged queue retains this exact admitted front.
        unsafe {
            depot::raw::Hooks::<{ mux::REAP_QUEUE }>::chain_pop(&*self, queue, index).idle();
        }
        let (handle, retry) = {
            let storage = &unsafe { self.entries.get_unchecked(index.get()) }.value;
            let slot: &Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { mem::raw::Storage::project(storage) };
            (
                binding
                    .domain
                    .handle(index.position(), storage.metadata().get()),
                slot.conn.view().is_retry_due(now),
            )
        };
        let token = if retry {
            binding.issuer.challenge()
        } else {
            None
        };
        let (closed, result) = {
            let storage = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
            let slot: &mut Slot<'d, C, DOMAIN, B, A::Session> =
                unsafe { mem::raw::Storage::project_mut(storage) };
            let conn = &mut slot.conn;
            conn.peer.reconcile.insert(conn::Effects::SCHEDULER);
            if conn
                .peer
                .application_deadline
                .is_some_and(|deadline| deadline <= now)
            {
                conn.peer.application_deadline = None;
                conn.peer.application_timeout = true;
                conn.peer.reconcile.set_ready(true);
            }
            let result = 'service: {
                if !conn.is_closing() {
                    let (_, pto) = match conn.try_pto() {
                        Ok(pto) => pto,
                        Err(error) => break 'service Err(transmit::Error::Timing(error)),
                    };
                    let effects = match conn.path.try_service(now, pto, token, &mut conn.control) {
                        Ok(effects) => effects,
                        Err(error) => break 'service Err(transmit::Error::Path(error)),
                    };
                    conn.peer.reconcile.merge(effects);
                }
                conn.try_loss(now).map_err(transmit::Error::Timing)
            };
            (conn.egress.lifecycle.state == conn::State::Closed, result)
        };
        self.settle(binding, index, now, None);
        if closed {
            Identity::scope_mut(self, |brand, root| {
                root.retire(index, handle, handler.as_mut(), brand, now);
            });
        }
        result.map_err(|cause| errors::Transmit::new(handle, cause))?;
        Ok(drive::Step::Driven)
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
        let queue = &self.entries.state()[mux::DATAGRAM_QUEUE];
        let Some(index) = queue.first() else {
            return Ok(None);
        };
        let handle = {
            let storage = &unsafe { self.entries.get_unchecked(index.get()) }.value;
            let slot: &Slot<'d, (), DOMAIN, B, A::Session> =
                unsafe { mem::raw::Storage::project(storage) };
            if slot.conn.is_closing() {
                return Ok(None);
            }
            binding
                .domain
                .handle(index.position(), storage.metadata().get())
        };
        // SAFETY: Only immutable slot validation followed this exact front selection.
        unsafe {
            depot::raw::Hooks::<{ mux::DATAGRAM_QUEUE }>::chain_pop(self, queue, index).idle();
        }
        Identity::scope_mut(self, |brand, root| {
            let result = 'pull: {
                let storage = &mut unsafe { root.entries.get_unchecked_mut(index.get()) }.value;
                let slot: &mut Slot<'d, (), DOMAIN, B, A::Session> =
                    unsafe { mem::raw::Storage::project_mut(storage) };
                let mut conn = scope::Access::new(&mut slot.conn, brand.reborrow());
                let bound = match bridge.bind_input(handle, &mut conn) {
                    Ok(Some(bound)) => bound,
                    Ok(None) => break 'pull Ok(None),
                    Err(error) => break 'pull Err(error),
                };
                let data = conn.machine.receive.datagrams.pop_front();
                let pending = bridge.has_input(&mut conn);
                conn.set_ready(pending);
                Ok(data.map(|data| (bound.attempt_id(), data)))
            };
            root.settle(binding, index, now, None);
            result
        })
    }

    pub(crate) fn pull_stream<P, K>(
        &mut self,
        binding: &mut router::Binding<'d, A, DOMAIN>,
        mut bridge: pin::Pin<&mut client::Bridge<'d, DOMAIN, P, K>>,
        now: time::Instant,
    ) -> Result<Option<(client::AttemptId, protocol::Stream<B>)>, errors::Access>
    where
        P: protocol::Protocol<'d, Receive = B>,
        K: client::Backoff,
    {
        let queue = &self.entries.state()[mux::STREAM_QUEUE];
        let Some(index) = queue.first() else {
            return Ok(None);
        };
        let handle = {
            let storage = &unsafe { self.entries.get_unchecked(index.get()) }.value;
            let slot: &Slot<'d, (), DOMAIN, B, A::Session> =
                unsafe { mem::raw::Storage::project(storage) };
            if slot.conn.is_closing() {
                return Ok(None);
            }
            binding
                .domain
                .handle(index.position(), storage.metadata().get())
        };
        // SAFETY: Only immutable slot validation followed this exact front selection.
        unsafe {
            depot::raw::Hooks::<{ mux::STREAM_QUEUE }>::chain_pop(self, queue, index).idle();
        }
        Identity::scope_mut(self, |brand, root| {
            let result = 'pull: {
                let storage = &mut unsafe { root.entries.get_unchecked_mut(index.get()) }.value;
                let slot: &mut Slot<'d, (), DOMAIN, B, A::Session> =
                    unsafe { mem::raw::Storage::project_mut(storage) };
                let mut conn = scope::Access::new(&mut slot.conn, brand.reborrow());
                let bound = match bridge.bind_input(handle, &mut conn) {
                    Ok(Some(bound)) => bound,
                    Ok(None) => break 'pull Ok(None),
                    Err(error) => break 'pull Err(error),
                };
                let input = if let Some(event) = conn.machine.streams.events.poll_mux() {
                    let (input, accept) = bridge.as_mut().receive(&mut conn, event.event());
                    conn.machine.streams.finish_mux(accept);
                    input
                } else {
                    None
                };
                let pending = bridge.has_input(&mut conn);
                conn.set_ready(pending);
                Ok(input.map(|input| (bound.attempt_id(), input)))
            };
            root.settle(binding, index, now, None);
            result
        })
    }
}

// SAFETY: admitted packed indices select the live row and bounded CID ordinal.
// The resulting storage loan retains this exact table borrow.
unsafe impl<'a, 'd, A, C, const DOMAIN: u8, B> depot::raw::Project<links::Index>
    for &'a Table<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    type Output = &'a mem::raw::Storage<local::Assigned>;

    unsafe fn project(self, index: links::Index) -> Self::Output {
        let node = unsafe { self.entries.get_unchecked(index.get() >> 4) };
        let slot: &Slot<'d, C, DOMAIN, B, A::Session> =
            unsafe { mem::raw::Storage::project(&node.value) };
        let ordinal = index.get() & 15;
        if ordinal == conn::MAX_ACTIVE_CONNECTION_IDS {
            &slot.alias
        } else {
            unsafe { &slot.conn.path.local.cids.slots.get_unchecked(ordinal).node }
        }
    }
}

unsafe impl<'a, 'd, A, C, const DOMAIN: u8, B> depot::raw::Project<links::Index>
    for &'a mut Table<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    type Output = &'a mut mem::raw::Storage<local::Assigned>;

    unsafe fn project(self, index: links::Index) -> Self::Output {
        let node = unsafe { self.entries.get_unchecked_mut(index.get() >> 4) };
        let slot: &mut Slot<'d, C, DOMAIN, B, A::Session> =
            unsafe { mem::raw::Storage::project_mut(&mut node.value) };
        let ordinal = index.get() & 15;
        if ordinal == conn::MAX_ACTIVE_CONNECTION_IDS {
            &mut slot.alias
        } else {
            unsafe {
                &mut slot
                    .conn
                    .path
                    .local
                    .cids
                    .slots
                    .get_unchecked_mut(ordinal)
                    .node
            }
        }
    }
}

unsafe impl<'d, A, C, const DOMAIN: u8, B, const PLANE: usize> depot::raw::Hooks<PLANE>
    for Table<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    unsafe fn hook_raw(&self, index: links::Index) -> &links::Hook {
        const { assert!(PLANE < mux::QUEUE_PLANES) };
        &unsafe { self.entries.get_unchecked(index.get()) }.hooks[PLANE]
    }
}

unsafe impl<'d, A, C, const DOMAIN: u8, B> depot::raw::TagStore for Table<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    type Head = links::raw::List;
    type Heads = [links::raw::List];

    fn heads(&self) -> &Self::Heads {
        &self.cids
    }

    fn is_node(&self, word: u32) -> bool {
        (word as usize) < mux::MAX_CONNECTIONS * 16
    }

    unsafe fn hook(&self, index: links::Index) -> &tagged::raw::Hook {
        unsafe { mem::raw::Storage::project(depot::raw::Project::project(&*self, index)) }.hook()
    }
}

impl<'d, A, C, const DOMAIN: u8, B> From<&Table<'d, A, C, DOMAIN, B>> for Admission
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    fn from(table: &Table<'d, A, C, DOMAIN, B>) -> Self {
        if !table.entries.state()[mux::FREE_QUEUE].is_empty() {
            Self::Available
        } else if table.retained != 0 {
            Self::Retained
        } else {
            Self::Full
        }
    }
}
