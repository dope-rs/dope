mod timers;
pub(super) use timers::Timers;

use crate::conn::wire::path::local::routes::{
    Notification, Resident, Slot,
    slot::{Epoch, Flags},
    tokens::Tokens,
};
use crate::{
    conn::{
        self, id, scope,
        wire::path::local::{self, ordinal::Ordinal},
    },
    errors,
    proto::path::Peer,
    runtime::mux::{self, auth, handler, router},
    stream,
    wire::packet::cid,
};
use dope::runtime::random;
use o3::{
    alloc::array,
    base::cell::region::Identity,
    depot::{
        self,
        array::Index,
        capacity, heap,
        queue::{indexed::planes, links, tagged},
    },
    mem,
};
use router::routing::issuer::Source as _;
use std::{num::NonZero, pin, time};

const CID_HASH_LANE: u64 = u64::from_be_bytes(*b"cidhash\0");

type Rows<T> = array::raw::Block<
    planes::Node<mem::raw::Storage<T, Epoch>, { mux::QUEUE_PLANES }>,
    capacity::Limit<{ mux::MAX_CONNECTIONS }>,
    [links::raw::Chain<u32>; mux::QUEUE_PLANES],
>;

pub(crate) struct Registry<'d, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv> {
    pub(crate) entries: Rows<Resident<'d, A, C, DOMAIN, B>>,
    pub(crate) cids: array::raw::Block<links::raw::List, usize, random::HashSeed>,
    pub(crate) active: u32,
    pub(super) retained: u32,
    timers: Timers,
}

impl<'d, A, C, const DOMAIN: u8, B> Registry<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    pub(super) fn try_new(
        slots: capacity::Limit<{ mux::MAX_CONNECTIONS }>,
        binding: &router::Binding<'d, A, DOMAIN>,
    ) -> Result<Self, router::Error> {
        Ok(Self {
            timers: Timers {
                heap: heap::raw::Capacity::try_new(slots)
                    .and_then(heap::raw::Capacity::allocate)
                    .map_err(router::Error::Deadlines)?,
            },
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
            active: 0,
            retained: 0,
        })
    }

    // SAFETY: the caller retains the initialized row through its queue, CID, or live handle.
    pub(super) unsafe fn slot_mut(
        &mut self,
        index: links::Index,
    ) -> &mut Resident<'d, A, C, DOMAIN, B> {
        unsafe {
            self.entries
                .get_unchecked_mut(index.get())
                .value
                .project_mut()
        }
    }

    // SAFETY: a queue membership retains a live row and its issued generation together.
    pub(super) unsafe fn issued(
        &mut self,
        index: links::Index,
        domain: id::Domain<A::Identity, DOMAIN>,
    ) -> (
        &mut Resident<'d, A, C, DOMAIN, B>,
        id::Handle<A::Identity, DOMAIN>,
    ) {
        let cell = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
        let handle = domain.handle(index.position(), cell.metadata().get());
        (unsafe { cell.project_mut() }, handle)
    }

    pub(super) fn pop<const PLANE: usize>(&self) -> Option<links::Index> {
        let queue = &self.entries.state()[PLANE];
        let index = queue.first()?;
        unsafe { depot::raw::Hooks::<PLANE>::chain_pop(self, queue, index) }.idle();
        Some(index)
    }

    pub(crate) fn deadline(&self) -> Option<time::Instant> {
        unsafe { self.timers.heap.heap_first() }.map(|entry| entry.1)
    }

    pub(crate) fn promote(&mut self, now: time::Instant) -> router::Step {
        if self.deadline().is_none_or(|due| due > now) {
            return router::Step::Idle;
        }
        // SAFETY: this due root owns a live row outside the REAP queue.
        unsafe {
            let (index, _) = heap::raw::Source::remove(&mut self.timers.heap, 0);
            depot::raw::Hooks::<{ mux::REAP_QUEUE }>::chain_push(
                self,
                &self.entries.state()[mux::REAP_QUEUE],
                index,
            );
        }
        router::Step::Driven
    }

    pub(super) fn input<const PLANE: usize>(
        &self,
        domain: id::Domain<A::Identity, DOMAIN>,
    ) -> Option<(links::Index, id::Handle<A::Identity, DOMAIN>)> {
        let queue = &self.entries.state()[PLANE];
        let index = queue.first()?;
        let storage = &unsafe { self.entries.get_unchecked(index.get()) }.value;
        let slot = unsafe { storage.project() };
        if slot.conn.protocol.egress.lifecycle.state.is_closing() {
            return None;
        }
        let handle = domain.handle(index.position(), storage.metadata().get());
        unsafe { depot::raw::Hooks::<PLANE>::chain_pop(self, queue, index) }.idle();
        Some((index, handle))
    }

    pub(crate) fn sync_queue<const PLANE: usize>(&self, index: links::Index, next: Option<bool>) {
        const { assert!(PLANE < mux::QUEUE_PLANES) };
        let Some(next) = next else { return };
        // SAFETY: The private operation retains this physical row and this plane.
        let hook = &unsafe { self.entries.get_unchecked(index.get()) }.hooks[PLANE];
        let linked = index.is_linked(hook);
        let queue = &self.entries.state()[PLANE];
        if next && !linked {
            unsafe { queue.link_back::<PLANE, _>(self, index, hook) };
        } else if !next && linked {
            unsafe { queue.detach_hook::<false, PLANE, _>(self, index, hook) }
                .0
                .idle();
        }
    }
    // SAFETY: the caller holds the initialized row unlinked from CID and reset-token ingress.
    pub(super) unsafe fn retire(
        &mut self,
        index: links::Index,
    ) -> mem::raw::Occupied<'_, Resident<'d, A, C, DOMAIN, B>> {
        let row = unsafe { depot::raw::Proof::new((&mut *self, index)) };
        Timers::schedule(row, None, conn::DeadlineMode::Exact);
        self.sync_queue::<{ mux::NOTIFY_QUEUE }>(index, Some(false));
        self.sync_queue::<{ mux::FLUSH_QUEUE }>(index, Some(false));
        self.sync_queue::<{ mux::APPLICATION_QUEUE }>(index, Some(false));
        self.sync_queue::<{ mux::STREAM_QUEUE }>(index, Some(false));
        self.sync_queue::<{ mux::DATAGRAM_QUEUE }>(index, Some(false));
        // SAFETY: retirement has detached every topology retaining this live row.
        let occupied = unsafe { self.entries.get_unchecked_mut(index.get()).value.occupy() };
        if occupied.get().flags.notification == Notification::Retained {
            self.retained -= 1;
        }
        self.active -= 1;
        occupied
    }
    pub(super) fn release_row(&self, index: links::Index) {
        let storage = &unsafe { self.entries.get_unchecked(index.get()) }.value;
        if storage.metadata().is_reusable() {
            self.sync_queue::<{ mux::FREE_QUEUE }>(index, Some(true));
        }
    }

    pub(super) fn unlink(&mut self, row: links::Index) {
        for ordinal in Index::<{ conn::MAX_ACTIVE_CONNECTION_IDS + 1 }>::iter() {
            let index = Ordinal::node(row, ordinal);
            let cell = unsafe { depot::raw::Project::project(&*self, index) };
            if let Some(value) = cell.get() {
                unsafe { value.hook().unlink(self, index) };
            }
        }
    }

    pub(crate) fn find_cid(
        &self,
        bytes: &[u8],
        hash: u64,
    ) -> Option<(links::Index, Option<local::Key>)> {
        let lane = hash as usize & (self.cids.len() - 1);
        let endpoint = unsafe { NonZero::new_unchecked(u32::MAX - lane as u32) };
        let mut next = tagged::raw::Head::first(unsafe { self.cids.get_unchecked(lane) });
        while let Some(index) = next {
            let assigned =
                unsafe { mem::raw::Storage::project(depot::raw::Project::project(self, index)) };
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

    fn link(&self, index: links::Index, hash: u64) {
        let lane = hash as usize & (self.cids.len() - 1);
        let endpoint = unsafe { NonZero::new_unchecked(u32::MAX - lane as u32) };
        let assigned =
            unsafe { mem::raw::Storage::project(depot::raw::Project::project(self, index)) };
        unsafe { assigned.hook().push::<true, _>(self, endpoint, index) };
    }

    pub(super) fn publish_cids(
        &mut self,
        row: links::Index,
        local: (cid::Id, u64),
        alias: Option<(cid::Id, u64)>,
    ) {
        self.active += 1;
        let index = Ordinal::node(row, Index::at::<0>());
        {
            let assigned = unsafe {
                mem::raw::Storage::project_mut(depot::raw::Project::project(&mut *self, index))
            };
            *assigned = local::Assigned::new(local.0, assigned.local(), index);
        }
        self.link(index, local.1);
        if let Some((value, hash)) = alias {
            let index = Ordinal::node(row, Index::at::<{ conn::MAX_ACTIVE_CONNECTION_IDS }>());
            unsafe { mem::raw::Storage::vacancy(depot::raw::Project::project(&mut *self, index)) }
                .insert(local::Assigned::new(value, None, index));
            self.link(index, hash);
        }
    }

    pub(super) fn reconcile(
        &mut self,
        row: links::Index,
        binding: &mut router::Binding<'d, A, DOMAIN>,
        resets: &mut Tokens,
    ) {
        let storage = &mut unsafe { self.entries.get_unchecked_mut(row.get()) }.value;
        let slot = unsafe { storage.project_mut() };
        resets.update(row, &mut slot.conn.protocol.path.peer);
        if !slot.conn.protocol.path.local.is_dirty() {
            return;
        }
        loop {
            let state = &mut unsafe { self.slot_mut(row) }.conn.protocol.path.local;
            let Some(ordinal) = Ordinal::pop(&mut state.removals) else {
                break;
            };
            let slot = unsafe { state.cids.slots.get_unchecked_mut(ordinal.get()) };
            if slot.cid.get().is_some() {
                continue;
            }
            let key = ordinal.key(slot.generation);
            match slot.generation.checked_add(1) {
                Some(next) => slot.generation = next,
                None => state.cids.burned |= ordinal.bit(),
            }
            let index = Ordinal::node(row, key.slot_index().widen());
            let cell = unsafe { depot::raw::Project::project(&*self, index) };
            let Some(value) = cell.get() else { continue };
            if value.local() != Some(key) {
                continue;
            }
            unsafe {
                value.hook().unlink(self, index);
                mem::raw::Storage::occupy(depot::raw::Project::project(&mut *self, index))
            }
            .clear();
        }
        let state = &mut unsafe { self.slot_mut(row) }.conn.protocol.path.local;
        let Some(issue) = state.issuance.get_mut() else {
            return;
        };
        state.cids.fill(issue, state.removals);
        loop {
            let state = &mut unsafe { self.slot_mut(row) }.conn.protocol.path.local;
            // SAFETY: issuing a CID never replaces the admitted issuance owner.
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
            let Some((value, hash)) = binding.next_cid(self, None) else {
                let state = &mut unsafe { self.slot_mut(row) }.conn.protocol.path.local;
                let issue: &mut local::Issuance =
                    unsafe { mem::raw::Storage::project_mut(&mut state.issuance) };
                issue.issues |= issued.bit();
                break;
            };
            let index = Ordinal::node(row, key.slot_index().widen());
            unsafe { mem::raw::Storage::vacancy(depot::raw::Project::project(&mut *self, index)) }
                .insert(local::Assigned::new(value, Some(key), index));
            self.link(index, hash);
            let state = &mut unsafe { self.slot_mut(row) }.conn.protocol.path.local;
            let cid: &mut local::Cid = unsafe {
                mem::raw::Storage::project_mut(
                    &mut key.slot_index().get_mut(&mut state.cids.slots).cid,
                )
            };
            let issue: &local::Issuance = unsafe { mem::raw::Storage::project(&state.issuance) };
            cid.reset_token = issue.secret.token_for(value.as_slice());
        }
    }
}

// SAFETY: admitted packed indices select the live row and bounded CID ordinal.
// The resulting storage loan retains this exact table borrow.
unsafe impl<'a, 'd, A, C, const DOMAIN: u8, B> depot::raw::Project<links::Index>
    for &'a Registry<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    type Output = &'a mem::raw::Storage<local::Assigned>;

    unsafe fn project(self, index: links::Index) -> Self::Output {
        let node = unsafe { self.entries.get_unchecked(index.get() >> 4) };
        let slot = unsafe { node.value.project() };
        let ordinal = index.get() & 15;
        if ordinal == conn::MAX_ACTIVE_CONNECTION_IDS {
            &slot.alias
        } else {
            let slots = &slot.conn.protocol.path.local.cids.slots;
            unsafe { &slots.get_unchecked(ordinal).node }
        }
    }
}

unsafe impl<'a, 'd, A, C, const DOMAIN: u8, B> depot::raw::Project<links::Index>
    for &'a mut Registry<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    type Output = &'a mut mem::raw::Storage<local::Assigned>;

    unsafe fn project(self, index: links::Index) -> Self::Output {
        let node = unsafe { self.entries.get_unchecked_mut(index.get() >> 4) };
        let slot = unsafe { node.value.project_mut() };
        let ordinal = index.get() & 15;
        if ordinal == conn::MAX_ACTIVE_CONNECTION_IDS {
            &mut slot.alias
        } else {
            let slots = &mut slot.conn.protocol.path.local.cids.slots;
            unsafe { &mut slots.get_unchecked_mut(ordinal).node }
        }
    }
}

unsafe impl<'d, A, C, const DOMAIN: u8, B, const PLANE: usize> depot::raw::Hooks<PLANE>
    for Registry<'d, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    unsafe fn hook_raw(&self, index: links::Index) -> &links::Hook {
        const { assert!(PLANE < mux::QUEUE_PLANES) };
        &unsafe { self.entries.get_unchecked(index.get()) }.hooks[PLANE]
    }
}

unsafe impl<'d, A, C, const DOMAIN: u8, B> depot::raw::TagStore for Registry<'d, A, C, DOMAIN, B>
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
        unsafe { mem::raw::Storage::project(depot::raw::Project::project(self, index)) }.hook()
    }
}

impl<'d, A, C, const DOMAIN: u8, B> router::Opening<'_, 'd, A, C, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    pub(crate) fn install<H>(
        self,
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
        let index = self.index;
        let binding = &self.root.binding;
        let registry = &mut self.root.table.registry;
        conn.protocol.egress.lifecycle.deadline = match binding.opening_lifetime {
            Some(lifetime) => Some(
                conn::Timing::try_deadline(self.now, lifetime.get())
                    .map_err(|error| errors::Connect::Protocol(error.into()))?,
            ),
            None => None,
        };
        conn.protocol.path.address.bind(peer);
        let free = &registry.entries.state()[mux::FREE_QUEUE];
        unsafe { depot::raw::Hooks::<{ mux::FREE_QUEUE }>::chain_pop(registry, free, index) }
            .idle();
        let epoch = unsafe { registry.entries.get_unchecked_mut(index.get()) }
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
                registry.release_row(index);
                return Err(errors::Connect::ApplicationRejected);
            }
        };
        let storage = &mut unsafe { registry.entries.get_unchecked_mut(index.get()) }.value;
        // SAFETY: FREE admission retained this None value while metadata and the new connection were used.
        unsafe { storage.vacancy() }.insert(Slot {
            conn,
            alias: mem::raw::Storage::new(()),
            tls,
            connection: Some(app),
            peer_addr: peer,
            max_packet_bytes: self.limit,
            flags: Flags {
                notification: Notification::Pending,
                first_flush: true,
                stream_first: false,
            },
        });
        self.activate(alias);
        Ok(handle)
    }
}
