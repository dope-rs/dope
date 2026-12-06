mod timers;
mod tokens;
pub(super) use timers::Timers;

use crate::conn::wire::path::local::routes::{Notification, Slot};
use crate::{
    conn::{
        self, id,
        wire::path::local::{self, ordinal::Ordinal},
    },
    runtime::mux::{self, auth, router},
    stream,
    wire::packet::cid,
};
use dope::runtime::random;
use o3::{
    alloc::array,
    depot::{
        self,
        array::Index,
        capacity, heap,
        queue::{indexed::planes, links, tagged},
    },
    mem,
};
use router::routing::issuer::Source as _;
use std::{num::NonZero, time};
pub(super) use tokens::Tokens;

const CID_HASH_LANE: u64 = u64::from_be_bytes(*b"cidhash\0");
type Popped<'a, 'd, I, C, const DOMAIN: u8, B, T> = (
    links::Index,
    id::Handle<I, DOMAIN>,
    &'a mut Slot<'d, C, DOMAIN, B, T>,
);

type Rows<T> = array::raw::Block<
    planes::Node<mem::raw::Storage<T, Epoch>, { mux::QUEUE_PLANES }>,
    capacity::Limit<{ mux::MAX_CONNECTIONS }>,
    [links::raw::Chain<u32>; mux::QUEUE_PLANES],
>;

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

    fn is_reusable(&self) -> bool {
        self.generation != u32::MAX
    }

    /// Consumes the next generation retained by the private FREE front.
    pub(super) fn issue(&mut self) -> u32 {
        self.generation = self.generation.wrapping_add(u32::from(self.used));
        self.used = true;
        self.generation
    }
}

pub(crate) struct Registry<'d, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv> {
    pub(crate) entries: Rows<Slot<'d, C, DOMAIN, B, A::Session>>,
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
    ) -> &mut Slot<'d, C, DOMAIN, B, A::Session> {
        unsafe {
            self.entries
                .get_unchecked_mut(index.get())
                .value
                .project_mut()
        }
    }

    pub(super) fn pop<const PLANE: usize>(
        &mut self,
        domain: id::Domain<A::Identity, DOMAIN>,
    ) -> Option<Popped<'_, 'd, A::Identity, C, DOMAIN, B, A::Session>> {
        const {
            assert!(matches!(
                PLANE,
                mux::NOTIFY_QUEUE | mux::REAP_QUEUE | mux::STREAM_QUEUE | mux::DATAGRAM_QUEUE
            ))
        };
        let queue = &self.entries.state()[PLANE];
        let index = queue.first()?;
        if matches!(PLANE, mux::STREAM_QUEUE | mux::DATAGRAM_QUEUE) {
            // SAFETY: these input queues contain only initialized connections.
            let storage = &unsafe { self.entries.get_unchecked(index.get()) }.value;
            if unsafe { storage.project() }
                .conn
                .protocol
                .egress
                .lifecycle
                .state
                .is_closing()
            {
                return None;
            }
        }
        // SAFETY: removing this front hook retains its initialized storage and generation.
        unsafe { depot::raw::Hooks::<PLANE>::chain_pop(self, queue, index) }.idle();
        let cell = &mut unsafe { self.entries.get_unchecked_mut(index.get()) }.value;
        let handle = domain.handle(index.position(), cell.metadata().get());
        Some((index, handle, unsafe { cell.project_mut() }))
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
    ) -> mem::raw::Occupied<'_, Slot<'d, C, DOMAIN, B, A::Session>> {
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
        // SAFETY: the reset index is sized for every admitted row in this registry.
        unsafe { resets.update(row, &mut slot.conn.protocol.path.peer) };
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
