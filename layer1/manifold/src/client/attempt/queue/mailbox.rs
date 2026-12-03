use std::{
    cell,
    marker::PhantomData,
    mem::{self, ManuallyDrop, MaybeUninit, size_of},
    num::NonZero,
    task::Poll,
};

use dope_core::{
    driver::{
        result,
        route::{Identity, KeyTag, lease},
        schedule::{
            clock::timer,
            ready::{self, wake},
        },
        storage::Context,
    },
    executor::task::{self, context},
    io::socket,
};
use o3::{
    alloc::BoxSliceExt as _,
    base::{cell::region, num::bounded},
    depot::{
        arena::slab::{self, entries},
        capacity,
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
        conn, open,
    },
    network::{
        connection::{
            pool::{self, outbound::AddressTable},
            slot::types,
        },
        wire,
    },
};

/// One attempt queue and its exact-generation receipt slots.
pub struct Domain<'d, T, C, O, ID: Identity = KeyTag<0>>
where
    T: dope_net::Transport,
{
    table: storage::Table<'d, T, ID>,
    route: cell::Cell<Option<lease::Claim<'d, ID>>>,
    slots: Box<[Slot<'d, C, O, ID>]>,
}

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
    free: slab::raw::Vacant<
        'source,
        storage::Node<'d, T, ID>,
        attempt::Tag<'d, ID>,
        { u32::MAX },
        entries::Interior,
        1,
        true,
        true,
    >,
}

/// Owns one receipt slot and pins its exact attempt generation.
#[must_use = "an attempt must be polled or cancelled"]
pub struct Lease<'source, 'd, T: dope_net::Transport, C, O, ID: Identity = KeyTag<0>> {
    slot: &'source Slot<'d, C, O, ID>,
    lease: ManuallyDrop<queue::Lease<'source, 'd, T, ID>>,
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
        let key = attempt::Id {
            handle: storage::Key::new(
                bounded::raw::U32::from_one(free.index().position()),
                free.key().generation(),
            ),
        };
        // SAFETY: this source's live vacancy is inside the identical, fixed slot capacity.
        // Every mailbox owner clears its slot before releasing the paired queue
        // generation; the retained vacancy therefore also proves this slot vacant.
        let slot = unsafe { self.slots.get_unchecked(key.index().into_usize()) };
        slot.key.set(Some(key));
        let slot = Reservation(slot);
        Ok(Vacant {
            table: &self.table,
            free,
            slot,
        })
    }

    pub(in crate::client) fn take(&self) -> Option<(attempt::Id<'d, ID>, pool::Key<'d, ID>)> {
        let table = &self.table;
        let index = table.heads[1].first()?;
        // SAFETY: lane 1 retains this exact initialized, unborrowed cancelled row.
        let mut entry = unsafe { storage::raw::admit(table, index) };
        let key = attempt::Id {
            handle: storage::Key::new(
                bounded::raw::U32::from_one(index.position()),
                entry.key().generation(),
            ),
        };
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
        let key = attempt::Id {
            handle: storage::Key::new(
                bounded::raw::U32::from_one(index.position()),
                entry.key().generation(),
            ),
        };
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

impl<'source, 'd, T: dope_net::Transport, C, O, ID: Identity> task::Fiber<'d>
    for Lease<'source, 'd, T, C, O, ID>
{
    type Output = (O, queue::Lease<'source, 'd, T, ID>);

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        match this.slot.poll(cx.completion()) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(outcome) => {
                // SAFETY: the terminal slot transition consumes O once. The owning
                // task drops this Fiber before exposing Output, so the returned
                // queue generation cannot be released or reused before that Drop.
                let lease = unsafe { ManuallyDrop::take(&mut this.lease) };
                Poll::Ready((outcome, lease))
            }
        }
    }
}

impl<'source, 'd, T: dope_net::Transport, C, O, ID: Identity> Lease<'source, 'd, T, C, O, ID> {
    pub fn cancel(self) -> Cancellation<O> {
        let mut this = ManuallyDrop::new(self);
        let outcome = this.slot.cancel();
        // SAFETY: the consumed unpublished-to-task owner retains its queue
        // generation. Payload ownership ended above, before native cancellation.
        let lease = unsafe { ManuallyDrop::take(&mut this.lease) };
        lease.cancel();
        outcome
    }
}

impl<T: dope_net::Transport, C, O, ID: Identity> Drop for Lease<'_, '_, T, C, O, ID> {
    fn drop(&mut self) {
        let slot = self.slot;
        if slot.initialized.get() {
            slot.initialized.set(false);
            slot.key.set(None);
            // SAFETY: this lease owns the initialized field. The cleared header
            // rejects reentry before its payload is dropped in place.
            unsafe {
                (*slot.value.get())
                    .assume_init_mut()
                    .clear(slot.settled.get())
            };
            // SAFETY: only a live pending or settled payload retains this queue
            // owner. Terminal polling moved it out and cleared the slot before
            // the owning task immediately destroys this Fiber.
            unsafe { ManuallyDrop::drop(&mut self.lease) };
        }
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
        let key = attempt::Id {
            handle: storage::Key::new(
                bounded::raw::U32::from_one(index.position()),
                free.key().generation(),
            ),
        };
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
        let slot = slot.insert(context);
        Lease {
            slot,
            lease: ManuallyDrop::new(lease),
        }
    }
}

const _: () = {
    assert!(
        size_of::<Domain<'static, dope_net::tcp::Tcp, (), ()>>()
            == size_of::<storage::Table<'static, dope_net::tcp::Tcp, KeyTag<0>>>()
                + size_of::<cell::Cell<Option<lease::Claim<'static, KeyTag<0>>>>>()
                + size_of::<[usize; 2]>()
    );
    assert!(
        size_of::<Vacant<'static, 'static, dope_net::tcp::Tcp, (), ()>>()
            == size_of::<
                slab::raw::Vacant<
                    'static,
                    storage::Node<'static, dope_net::tcp::Tcp, KeyTag<0>>,
                    attempt::Tag<'static, KeyTag<0>>,
                    { u32::MAX },
                    entries::Interior,
                    1,
                    true,
                    true,
                >,
            >() + 2 * size_of::<usize>()
    );
    assert!(
        size_of::<Lease<'static, 'static, dope_net::tcp::Tcp, (), ()>>()
            == size_of::<queue::Lease<'static, 'static, dope_net::tcp::Tcp>>() + size_of::<usize>()
    );
    assert!(
        size_of::<Option<Lease<'static, 'static, dope_net::tcp::Tcp, (), ()>>>()
            == size_of::<Lease<'static, 'static, dope_net::tcp::Tcp, (), ()>>()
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

struct Slot<'d, C, O, ID: Identity> {
    key: cell::Cell<Option<attempt::Id<'d, ID>>>,
    initialized: cell::Cell<bool>,
    settled: cell::Cell<bool>,
    value: cell::UnsafeCell<MaybeUninit<Value<'d, C, O>>>,
}

union Value<'d, C, O> {
    pending: ManuallyDrop<(C, Option<wake::Waker<'d>>)>,
    settled: ManuallyDrop<O>,
}

struct Reservation<'a, 'd, C, O, ID: Identity>(&'a Slot<'d, C, O, ID>);

impl<'d, C, O, ID: Identity> Slot<'d, C, O, ID> {
    const fn new() -> Self {
        Self {
            key: cell::Cell::new(None),
            initialized: cell::Cell::new(false),
            settled: cell::Cell::new(false),
            value: cell::UnsafeCell::new(MaybeUninit::uninit()),
        }
    }

    fn try_settle(
        &self,
        key: attempt::Id<'d, ID>,
        outcome: O,
    ) -> Result<(C, Option<wake::Waker<'d>>), (Conflict<'d, ID>, O)> {
        let Some(current) = self.key.get() else {
            return Err((Conflict::Vacant(key), outcome));
        };
        if !self.initialized.get() {
            return Err((Conflict::Busy(key), outcome));
        }
        let settled = self.settled.get();
        if current != key || settled {
            let cause = if settled {
                Conflict::Settled { key, current }
            } else {
                Conflict::Pending { key, current }
            };
            return Err((cause, outcome));
        }
        self.initialized.set(false);
        let pointer = self.value.get().cast::<Value<'d, C, O>>();
        // SAFETY: the admitted generation owns the initialized pending field.
        let (context, waiter) =
            ManuallyDrop::into_inner(unsafe { (&raw const (*pointer).pending).read() });
        // SAFETY: the pending field was consumed; the same storage is now vacant.
        unsafe { (&raw mut (*pointer).settled).write(ManuallyDrop::new(outcome)) };
        self.settled.set(true);
        self.initialized.set(true);
        Ok((context, waiter))
    }

    fn poll(&self, waiter: wake::Waker<'d>) -> Poll<O> {
        if !self.initialized.get() {
            return Poll::Pending;
        }
        let pointer = self.value.get().cast::<Value<'d, C, O>>();
        if !self.settled.get() {
            // SAFETY: the live lease pins this generation; Waker is Copy and
            // replacing it cannot call user code or enter this slot again.
            let pending = unsafe { &mut (*pointer).pending };
            pending.1 = Some(waiter);
            return Poll::Pending;
        }
        self.initialized.set(false);
        self.key.set(None);
        // SAFETY: the settled field is consumed once before exposing the result.
        Poll::Ready(ManuallyDrop::into_inner(unsafe {
            (&raw const (*pointer).settled).read()
        }))
    }

    fn cancel(&self) -> Cancellation<O> {
        let live = self.initialized.replace(false);
        self.key.set(None);
        if !live {
            return Cancellation::Pending;
        }
        let pointer = self.value.get().cast::<Value<'d, C, O>>();
        if self.settled.get() {
            // SAFETY: the settled field is initialized and its owner is consumed.
            Cancellation::Settled(ManuallyDrop::into_inner(unsafe {
                (&raw const (*pointer).settled).read()
            }))
        } else {
            // SAFETY: the pending field is initialized; the cleared header
            // rejects reentry before dropping its context.
            unsafe { ManuallyDrop::drop(&mut (*pointer).pending) };
            Cancellation::Pending
        }
    }
}

impl<'a, 'd, C, O, ID: Identity> Reservation<'a, 'd, C, O, ID> {
    fn insert(self, context: C) -> &'a Slot<'d, C, O, ID> {
        let slot = self.0;
        mem::forget(self);
        let pointer = slot.value.get().cast::<Value<'d, C, O>>();
        // SAFETY: the consumed reservation exclusively owns vacant storage.
        unsafe { (&raw mut (*pointer).pending).write(ManuallyDrop::new((context, None))) };
        slot.settled.set(false);
        slot.initialized.set(true);
        slot
    }
}

impl<C, O, ID: Identity> Drop for Reservation<'_, '_, C, O, ID> {
    fn drop(&mut self) {
        self.0.key.set(None);
    }
}

impl<C, O, ID: Identity> Drop for Slot<'_, C, O, ID> {
    fn drop(&mut self) {
        let live = mem::replace(self.initialized.get_mut(), false);
        *self.key.get_mut() = None;
        if live {
            // SAFETY: exclusive destruction retains the original variant bit.
            // Its header is vacant before the payload's destructor can run.
            unsafe {
                self.value
                    .get_mut()
                    .assume_init_mut()
                    .clear(*self.settled.get_mut());
            }
        }
    }
}

impl<C, O> Value<'_, C, O> {
    unsafe fn clear(&mut self, settled: bool) {
        // SAFETY: the caller owns the initialized field selected by this bit.
        unsafe {
            if settled {
                ManuallyDrop::drop(&mut self.settled);
            } else {
                ManuallyDrop::drop(&mut self.pending);
            }
        }
    }
}

const _: () = {
    assert!(size_of::<Slot<'static, (), (), KeyTag<0>>>() == 4 * size_of::<usize>());
    assert!(size_of::<Slot<'static, u64, u64, KeyTag<0>>>() == 5 * size_of::<usize>());
};

impl<'a, 'd, T: dope_net::Transport, C, O, ID: Identity> attempt::Contract<'d, ID>
    for &'a Domain<'d, T, C, O, ID>
{
    type Receipt = &'a Domain<'d, T, C, O, ID>;

    fn receipt(&self) -> Self::Receipt {
        *self
    }

    fn claim(&self, _: &mut Context<'_, 'd>) -> Result<lease::Claim<'d, ID>, creation::Error>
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
