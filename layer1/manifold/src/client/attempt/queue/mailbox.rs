use std::{cell, marker::PhantomData, mem::size_of, task::Poll};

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
    executor::task::{self, context},
    io::socket,
};
use o3::{
    alloc::BoxSliceExt as _,
    base::cell::region,
    depot::{
        arena::slab::{self, entries},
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
            queue::{
                self,
                entry::{Pending, Phase},
                storage,
            },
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
    pub(super) slot: storage::raw::Reservation<'source, 'd, C, O>,
    pub(super) table: &'source storage::Table<'d, T, ID>,
    pub(super) free: Vacancy<'source, 'd, T, ID>,
}

/// Retains the attempt until its outcome and queue generation are consumed.
#[must_use = "an attempt must be polled or cancelled"]
pub struct Lease<'source, 'd, T: dope_net::Transport, C, O, ID: Identity = KeyTag<0>> {
    pub(super) slot: &'source storage::raw::Slot<'d, C, O>,
    pub(super) table: &'source storage::Table<'d, T, ID>,
    pub(super) index: links::Index,
}

impl<'source, 'd, T: dope_net::Transport, C, O, ID: Identity> task::Fiber<'d>
    for Lease<'source, 'd, T, C, O, ID>
{
    type Output = (O, queue::Lease<'source, 'd, T, ID>);

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        storage::raw::poll(this.get_mut(), cx.completion())
    }
}

impl<T: dope_net::Transport, C, O, ID: Identity> Lease<'_, '_, T, C, O, ID> {
    pub fn cancel(self) -> Cancellation<O> {
        storage::raw::cancel(self)
    }
}

impl<T: dope_net::Transport, C, O, ID: Identity> Drop for Lease<'_, '_, T, C, O, ID> {
    fn drop(&mut self) {
        storage::raw::discard(self);
    }
}

/// One attempt queue and its exact-generation receipt slots.
pub struct Domain<'d, T, C, O, ID: Identity = KeyTag<0>>
where
    T: dope_net::Transport,
{
    pub(super) table: storage::Table<'d, T, ID>,
    route: cell::Cell<Option<Claim<'d, ID>>>,
    pub(super) slots: Box<[storage::raw::Slot<'d, C, O>]>,
}

impl<'d, T, C, O, ID: Identity> Domain<'d, T, C, O, ID>
where
    T: dope_net::Transport,
{
    pub fn try_new(
        capacity: capacity::Count,
        store: &mut Context<'_, 'd>,
    ) -> Result<Self, creation::Error> {
        let slots = Box::try_init(capacity.get(), storage::raw::Slot::new)
            .map_err(creation::Error::Allocation)?;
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
        storage::raw::reserve(self).map_err(Error::Queue)
    }

    pub(in crate::client) fn take(&self) -> Option<(attempt::Id<'d, ID>, pool::Key<'d, ID>)> {
        storage::raw::cancelled(&self.table)
    }

    pub(in crate::client) fn poll(
        &self,
    ) -> Option<(attempt::Id<'d, ID>, attempt::StreamTarget<T>)> {
        storage::raw::open(&self.table)
    }

    pub(in crate::client) fn defer(
        &self,
        key: attempt::Id<'d, ID>,
        plan: attempt::StreamTarget<T>,
    ) -> Result<(), storage::Error<attempt::Tag<'d, ID>>> {
        storage::raw::defer(&self.table, key, plan)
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
        storage::raw::publish(self, context, target)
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
        size_of::<Lease<'static, 'static, dope_net::tcp::Tcp, (), ()>>()
            == size_of::<queue::Lease<'static, 'static, dope_net::tcp::Tcp>>() + size_of::<usize>()
    );
    assert!(
        size_of::<Option<Lease<'static, 'static, dope_net::tcp::Tcp, (), ()>>>()
            == size_of::<Lease<'static, 'static, dope_net::tcp::Tcp, (), ()>>()
    );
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
