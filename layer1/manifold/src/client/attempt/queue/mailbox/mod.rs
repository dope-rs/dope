use std::{cell, marker::PhantomData, mem::size_of, num::NonZero};

use dope_core::{
    driver::{
        result,
        route::{Identity, KeyTag, lease::Claim},
        schedule::{
            clock::timer,
            ready::{self, wake},
        },
        storage::Context,
    },
    io::socket,
};
use o3::{
    alloc::BoxSliceExt as _,
    base::{cell::region, num::bounded},
    depot::{
        arena::slab::{self, entries, key},
        capacity,
        queue::links,
    },
};

use crate::{
    app::creation,
    client::{
        app::connect,
        attempt::{
            self, mode,
            queue::entry::{Entry, Pending, Phase},
            queue::{self, storage},
        },
        conn::{self, open},
    },
    network::{
        conn::{
            pool::{self, outbound::AddressTable},
            slot::types,
        },
        wire,
    },
};

mod lease;
pub use lease::Lease;
use lease::{Reservation, Slot};

fn id<'d, ID: Identity>(index: links::Index, epoch: key::Generation) -> attempt::Id<'d, ID> {
    attempt::Id {
        handle: storage::Key::new(bounded::raw::U32::from_one(index.position()), epoch),
    }
}

type Vacancy<'source, 'd, T, ID> = slab::raw::Vacant<
    'source,
    storage::Node<'d, T, ID>,
    attempt::Tag<'d, ID>,
    { u32::MAX },
    entries::Interior,
    1,
    true,
    true,
>;

/// One unpublished attempt generation paired with its receipt slot.
///
/// A completion receipt exists only after the context and target are published.
#[must_use = "dropping a vacant attempt releases its generation"]
pub struct Vacant<'source, 'd, T, C, O, ID: Identity = KeyTag<0>>
where
    T: dope_net::Transport,
{
    slot: Reservation<'source, 'd, C, O, ID>,
    table: &'source storage::Table<'d, T, ID>,
    free: Vacancy<'source, 'd, T, ID>,
}

/// One attempt queue and its exact-generation receipt slots.
pub struct Domain<'d, T, C, O, ID: Identity = KeyTag<0>>
where
    T: dope_net::Transport,
{
    table: storage::Table<'d, T, ID>,
    route: cell::Cell<Option<Claim<'d, ID>>>,
    slots: Box<[Slot<'d, C, O, ID>]>,
}

impl<'d, T, C, O, ID: Identity> Domain<'d, T, C, O, ID>
where
    T: dope_net::Transport,
{
    pub fn try_new(
        capacity: capacity::Count,
        store: &mut Context<'_, 'd>,
    ) -> Result<Self, creation::Error> {
        let slots =
            Box::try_init(capacity.get(), Slot::new).map_err(creation::Error::Allocation)?;
        let table = storage::Table::try_new(capacity).map_err(creation::Error::Queue)?;
        let route = store
            .reborrow()
            .try_reserve::<ID>()
            .map_err(creation::Error::Route)?;
        Ok(Self {
            table,
            route: cell::Cell::new(Some(route)),
            slots,
        })
    }

    pub fn has_room(&self) -> bool {
        !self.table.nodes.is_full()
    }

    pub fn is_exhausted(&self) -> bool {
        self.table.nodes.capacity() != 0 && self.table.nodes.remaining() == capacity::Count::EMPTY
    }

    pub fn try_reserve(&self) -> Result<Vacant<'_, 'd, T, C, O, ID>, Error<'d, ID>> {
        let free = self
            .table
            .nodes
            .try_vacancy()
            .map_err(Error::Queue)?
            .reserve();
        let key = id(free.index(), free.key().generation());
        // SAFETY: the queue and its receipts have identical capacity. The vacancy
        // pins this index after the previous lease has cleared its slot.
        let slot = unsafe { self.slots.get_unchecked(key.index().into_usize()) };
        Ok(Vacant {
            table: &self.table,
            free,
            slot: slot.reserve(key),
        })
    }

    pub(in crate::client) fn take(&self) -> Option<(attempt::Id<'d, ID>, pool::Key<'d, ID>)> {
        let table = &self.table;
        let index = table.heads[1].first()?;
        // SAFETY: lane 1 retains this exact initialized, unborrowed cancelled row.
        let mut entry = unsafe { storage::raw::admit(table, index) };
        let key = id(index, entry.key().generation());
        // SAFETY: finish is lane 1's sole producer and preserves its binding.
        let binding = unsafe { storage::Node::state(&mut entry).cancel() };
        // SAFETY: no callback intervenes in this admitted front's unlink/removal.
        unsafe {
            entry.get().hook.unlink_front(
                table,
                const { NonZero::<u32>::MIN.saturating_add(u32::MAX - 2) },
                index,
            );
        }
        entry.discard();
        Some((key, binding))
    }

    pub(in crate::client) fn poll(
        &self,
    ) -> Option<(attempt::Id<'d, ID>, attempt::StreamTarget<T>)> {
        let table = &self.table;
        let index = table.heads[0].first()?;
        // SAFETY: lane 0 retains this exact initialized, unborrowed queued row.
        let mut entry = unsafe { storage::raw::admit(table, index) };
        let key = id(index, entry.key().generation());
        table.clear(key);
        // SAFETY: publication/defer store Queued before linking into lane 0.
        let target = unsafe { storage::Node::state(&mut entry).open() };
        // SAFETY: the same front remains admitted through the non-callback transition.
        unsafe {
            entry.get().hook.unlink_front(
                table,
                const { NonZero::<u32>::MIN.saturating_add(u32::MAX - 1) },
                index,
            );
        }
        drop(entry);
        Some((key, target))
    }

    pub(in crate::client) fn defer(
        &self,
        key: attempt::Id<'d, ID>,
        plan: attempt::StreamTarget<T>,
    ) -> Result<(), storage::Error<attempt::Tag<'d, ID>>> {
        let table = &self.table;
        let mut entry = table.try_slot(key)?;
        *storage::Node::state(&mut entry) = Entry::queued(plan);
        table.deferred.set(Some(key));
        let index = key.handle.index().into();
        table.detach(&entry, index);
        // SAFETY: this admitted hook is detached and stores Queued before publication.
        unsafe {
            entry.get().hook.push::<true, _>(
                table,
                const { NonZero::<u32>::MIN.saturating_add(u32::MAX - 1) },
                index,
            );
        }
        Ok(())
    }

    pub(in crate::client) fn reject(
        &self,
        key: attempt::Id<'d, ID>,
    ) -> Result<(), storage::Error<attempt::Tag<'d, ID>>> {
        let mut entry = self.table.try_slot(key)?;
        storage::Node::state(&mut entry).done();
        Ok(())
    }

    pub(in crate::client) fn disconnect(
        &self,
        key: attempt::Id<'d, ID>,
    ) -> Result<(), storage::Error<attempt::Tag<'d, ID>>> {
        let table = &self.table;
        let mut entry = table.try_slot(key)?;
        let state = storage::Node::state(&mut entry);
        let index = key.handle.index().into();
        if matches!(state.phase(), Phase::Active | Phase::Cancelled) {
            table.remove(entry, index);
        } else {
            state.done();
            table.detach(&entry, index);
        }
        table.clear(key);
        Ok(())
    }

    pub(in crate::client) fn bind(
        &self,
        key: attempt::Id<'d, ID>,
        local: pool::Key<'d, ID>,
    ) -> Result<(), storage::Error<attempt::Tag<'d, ID>>> {
        let mut entry = self.table.try_slot(key)?;
        storage::Node::state(&mut entry).bind(local);
        Ok(())
    }

    pub(in crate::client) fn failed(
        &self,
        key: attempt::Id<'d, ID>,
    ) -> Result<attempt::Transition, storage::Error<attempt::Tag<'d, ID>>> {
        let table = &self.table;
        let mut entry = table.try_slot(key)?;
        let state = storage::Node::state(&mut entry);
        Ok(match state.phase() {
            Phase::Cancelled => {
                table.remove(entry, key.handle.index().into());
                attempt::Transition::Stale
            }
            Phase::Done => attempt::Transition::Stale,
            Phase::Opening | Phase::Submitted => {
                state.done();
                attempt::Transition::Applied
            }
            _ => attempt::Transition::Applied,
        })
    }

    pub(in crate::client) fn close(
        &self,
        key: attempt::Id<'d, ID>,
    ) -> Result<Option<attempt::Completion<'_, 'd, ID, &Self>>, storage::Error<attempt::Tag<'d, ID>>>
    {
        let mut entry = self.table.try_slot(key)?;
        let state = storage::Node::state(&mut entry);
        if !matches!(state.phase(), Phase::Opening | Phase::Submitted) {
            return Ok(None);
        }
        state.done();
        Ok(Some(attempt::Completion {
            key,
            source: self,
            owner: PhantomData,
        }))
    }
}

impl<'source, 'd, T, C, O, ID: Identity> Vacant<'source, 'd, T, C, O, ID>
where
    T: dope_net::Transport,
{
    pub fn start(
        self,
        context: C,
        target: attempt::StreamTarget<T>,
    ) -> Lease<'source, 'd, T, C, O, ID> {
        let Self { table, free, slot } = self;
        let index = free.index();
        let key = id(index, free.key().generation());
        let entry = free.occupy(storage::Node::new(index, Entry::queued(target)));
        // SAFETY: this reservation initialized the detached hook at this exact index.
        unsafe {
            entry.get().hook.push::<false, _>(
                table,
                const { NonZero::<u32>::MIN.saturating_add(u32::MAX - 1) },
                index,
            );
        }
        drop(entry);
        // SAFETY: publication creates the sole lease for this Queued generation.
        let lease = queue::Lease::new(unsafe { queue::Held::new((table, key)) });
        slot.publish(context, lease)
    }
}
impl<'source, 'domain, 'd, T, C, O, ID: Identity>
    attempt::Completion<'source, 'd, ID, &'domain Domain<'d, T, C, O, ID>>
where
    T: dope_net::Transport,
{
    pub fn try_settle(
        &self,
        outcome: O,
    ) -> Result<(C, Option<wake::Waker<'d>>), (Error<'d, ID>, O)> {
        let id = self.id();
        let Some(slot) = self.source.slots.get(id.index().into_usize()) else {
            return Err((
                Error::Index {
                    key: id,
                    len: self.source.slots.len(),
                },
                outcome,
            ));
        };
        slot.try_settle(id, outcome)
            .map_err(|(cause, outcome)| (Error::Slot(cause), outcome))
    }
}

const _: () = {
    assert!(
        size_of::<Vacant<'static, 'static, dope_net::tcp::Tcp, (), ()>>()
            == size_of::<Vacancy<'static, 'static, dope_net::tcp::Tcp, KeyTag<0>>>()
                + 2 * size_of::<usize>()
    );
    assert!(
        size_of::<Domain<'static, dope_net::tcp::Tcp, (), ()>>()
            == size_of::<storage::Table<'static, dope_net::tcp::Tcp, KeyTag<0>>>()
                + size_of::<cell::Cell<Option<Claim<'static, KeyTag<0>>>>>()
                + size_of::<[usize; 2]>()
    );
};

/// Failure of the exact attempt/mailbox operation, with both identities retained.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error<'d, ID: Identity = KeyTag<0>> {
    Queue(slab::Vacancy),
    Index {
        key: attempt::Id<'d, ID>,
        len: usize,
    },
    Slot(Conflict<'d, ID>),
}

/// Requested attempt and the generation that prevents its transition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Conflict<'d, ID: Identity = KeyTag<0>> {
    Busy(attempt::Id<'d, ID>),
    Vacant(attempt::Id<'d, ID>),
    Pending {
        key: attempt::Id<'d, ID>,
        current: attempt::Id<'d, ID>,
    },
    Settled {
        key: attempt::Id<'d, ID>,
        current: attempt::Id<'d, ID>,
    },
}

/// Cancellation retains any outcome requiring reclamation by its owner.
#[derive(Clone, Copy, PartialEq, Eq)]
#[must_use = "a settled cancellation outcome must be reclaimed"]
pub enum Cancellation<O> {
    Pending,
    Settled(O),
}

const _: () = assert!(size_of::<Error<'static>>() == size_of::<[usize; 3]>());

impl<'a, 'd, T: dope_net::Transport, C, O, ID: Identity> attempt::Contract<'d, ID>
    for &'a Domain<'d, T, C, O, ID>
{
    type Receipt = &'a Domain<'d, T, C, O, ID>;

    fn reported<'source>(
        &'source self,
        key: attempt::Id<'d, ID>,
    ) -> attempt::Completion<'source, 'd, ID, Self::Receipt> {
        attempt::Completion {
            key,
            source: *self,
            owner: PhantomData,
        }
    }

    fn claim(&self, _: &mut Context<'_, 'd>) -> Result<Claim<'d, ID>, creation::Error>
    where
        ID: 'd,
    {
        self.route.take().ok_or(creation::Error::Config(
            crate::ConfigError::ConnectorRouteUnavailable,
        ))
    }

    fn is_runnable(&self, retry: &timer::Alarm<'d>) -> bool {
        let table = &self.table;
        table.heads[1].first().is_some()
            || (table.deferred.get().is_none()
                && table.heads[0].first().is_some()
                && !retry.is_armed())
    }
}

impl<'d, T: dope_net::Transport, C, O, ID: Identity> attempt::Control<'d, T, ID>
    for &Domain<'d, T, C, O, ID>
{
    type Mode = mode::Local;
    type Discovery = ();
    type Error = storage::Error<attempt::Tag<'d, ID>>;

    fn capacity(&self) -> capacity::Count {
        capacity::Count::new(self.table.nodes.capacity() as u32)
    }

    fn is_pending(&self) -> bool {
        self.table.heads[0].first().is_some()
    }

    fn rejected(
        &mut self,
        _: attempt::Id<'d, ID>,
        error: result::SubmitError,
    ) -> result::SubmitError {
        error
    }

    fn kill(
        &mut self,
        key: attempt::Id<'d, ID>,
        _: Option<open::Exhaustion>,
    ) -> Result<(), Self::Error> {
        self.disconnect(key)
    }
}

impl<'d, T: dope_net::Transport, C, O, ID: Identity> attempt::Connected<'d, T, ID, connect::Full>
    for &Domain<'d, T, C, O, ID>
{
    type Target = ();

    fn connected(
        &mut self,
        key: attempt::Id<'d, ID>,
        _: &region::Token<region::Identity<'d, 1>>,
    ) -> Result<attempt::Connection, Self::Error> {
        let mut entry = self.table.try_slot(key)?;
        let state = storage::Node::state(&mut entry);
        Ok(if matches!(state.phase(), Phase::Submitted) {
            state.pending = Pending::Connected;
            attempt::Connection::Applied(())
        } else {
            attempt::Connection::Stale
        })
    }

    fn activation<'source, 'w, W>(
        &'source self,
        key: attempt::Id<'d, ID>,
        _: (),
        control: &types::Control<'w, 'd, ID, W>,
        peers: &'source AddressTable<'d, ID, T::Prepared>,
        lifetime: conn::Lifetime<'d, ID>,
        ready: ready::Target<'d>,
    ) -> conn::Activation<'source, 'd, ID, Self::Receipt>
    where
        'd: 'w,
        ID: 'w,
        W: wire::Spec + 'w,
    {
        conn::Activation::new(
            key,
            self,
            socket::Prepared::view(peers.prepared(control)),
            lifetime,
            ready,
        )
    }
}
