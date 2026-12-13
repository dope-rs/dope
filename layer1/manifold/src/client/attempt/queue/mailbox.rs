use crate::client::AttemptError;
use std::{marker::PhantomData, mem::size_of, task::Poll};

use dope_core::{
    driver::{
        result,
        route::{Identity, KeyTag},
        schedule::{
            clock::timer,
            ready::{self, wake},
        },
    },
    io::socket,
};
use o3::{
    base::cell::region,
    depot::{
        arena::slab::{self, entries, key},
        capacity,
        queue::indexed::slab::{Node, PairError, Paired, Pending, Table, Vacancy},
    },
};

use crate::{
    app::creation,
    client::{
        app::connect,
        attempt::{self, queue},
        conn::{self, open},
    },
    network::conn::pool,
};

type Free<'a, 'd, T, ID> = slab::raw::Vacant<
    'a,
    Node<attempt::StreamTarget<T>, pool::Key<'d, ID>>,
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
    vacant: Vacancy<
        'source,
        attempt::StreamTarget<T>,
        pool::Key<'d, ID>,
        attempt::Tag<'d, ID>,
        C,
        wake::Address<'d>,
        O,
    >,
}

/// Retains the attempt until its outcome and queue generation are consumed.
#[must_use = "an attempt must be polled or cancelled"]
pub struct Lease<'source, 'd, T: dope_net::Transport, C, O, ID: Identity = KeyTag<0>> {
    pending: Pending<
        'source,
        attempt::StreamTarget<T>,
        pool::Key<'d, ID>,
        attempt::Tag<'d, ID>,
        C,
        wake::Address<'d>,
        O,
    >,
}

impl<'source, 'd, T: dope_net::Transport, C, O, ID: Identity> Lease<'source, 'd, T, C, O, ID> {
    pub fn poll(&mut self, wake: wake::Address<'d>) -> Poll<(O, queue::Lease<'source, 'd, T, ID>)> {
        let Poll::Ready((outcome, held)) = self.pending.poll(wake) else {
            return Poll::Pending;
        };
        Poll::Ready((outcome, queue::Lease { held }))
    }
}

impl<T: dope_net::Transport, C, O, ID: Identity> Lease<'_, '_, T, C, O, ID> {
    pub fn cancel(self) -> Cancellation<O> {
        match self.pending.cancel() {
            Some(outcome) => Cancellation::Settled(outcome),
            None => Cancellation::Pending,
        }
    }
}

/// One attempt queue and its exact-generation receipt slots.
pub struct Domain<'d, T, C, O, ID: Identity = KeyTag<0>>
where
    T: dope_net::Transport,
{
    queue: Paired<
        attempt::StreamTarget<T>,
        pool::Key<'d, ID>,
        attempt::Tag<'d, ID>,
        C,
        wake::Address<'d>,
        O,
    >,
}

impl<'d, T, C, O, ID: Identity> Domain<'d, T, C, O, ID>
where
    T: dope_net::Transport,
{
    pub fn try_new(capacity: capacity::Count) -> Result<Self, creation::Error> {
        match Paired::try_new(capacity) {
            Ok(queue) => Ok(Self { queue }),
            Err(PairError::Allocation(error)) => Err(creation::Error::Allocation(error)),
            Err(PairError::Queue(error)) => Err(creation::Error::Queue(error)),
        }
    }

    pub fn has_room(&self) -> bool {
        !self.queue.is_full()
    }

    pub fn is_exhausted(&self) -> bool {
        self.queue.is_exhausted()
    }

    pub fn try_reserve(&self) -> Result<Vacant<'_, 'd, T, C, O, ID>, Error<'d, ID>> {
        let vacant = self.queue.try_reserve().map_err(Error::Queue)?;
        Ok(Vacant { vacant })
    }

    pub(in crate::client) fn take(&self) -> Option<(attempt::Id<'d, ID>, pool::Key<'d, ID>)> {
        let (handle, binding) = self.queue.table().cancelled()?;
        Some((attempt::Id { handle }, binding))
    }

    pub(in crate::client) fn poll(
        &self,
    ) -> Option<(attempt::Id<'d, ID>, attempt::StreamTarget<T>)> {
        let (handle, plan) = self.queue.take()?;
        Some((attempt::Id { handle }, plan))
    }

    pub(in crate::client) fn defer(
        &self,
        key: attempt::Id<'d, ID>,
        plan: attempt::StreamTarget<T>,
    ) -> Result<(), AttemptError<'d, ID>> {
        self.queue.table().try_defer(key.handle, plan)
    }

    pub(in crate::client) fn reject(
        &self,
        key: attempt::Id<'d, ID>,
    ) -> Result<(), AttemptError<'d, ID>> {
        self.queue.table().try_close(key.handle)?;
        Ok(())
    }

    pub(in crate::client) fn disconnect(
        &self,
        key: attempt::Id<'d, ID>,
    ) -> Result<(), AttemptError<'d, ID>> {
        self.queue.table().try_detach(key.handle)
    }

    pub(in crate::client) fn bind(
        &self,
        key: attempt::Id<'d, ID>,
        local: pool::Key<'d, ID>,
    ) -> Result<(), AttemptError<'d, ID>> {
        self.queue.table().try_bind(key.handle, local)
    }

    pub(in crate::client) fn failed(
        &self,
        key: attempt::Id<'d, ID>,
    ) -> Result<attempt::Transition, AttemptError<'d, ID>> {
        Ok(if self.queue.table().try_fail(key.handle)? {
            attempt::Transition::Applied
        } else {
            attempt::Transition::Stale
        })
    }

    pub(in crate::client) fn close(
        &self,
        key: attempt::Id<'d, ID>,
    ) -> Result<Option<attempt::Completion<'_, 'd, ID, &Self>>, AttemptError<'d, ID>> {
        if !self.queue.table().try_close(key.handle)? {
            return Ok(None);
        }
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
        Lease {
            pending: self.vacant.publish(target, context, None),
        }
    }

    pub fn start_wait(
        self,
        context: C,
        target: attempt::StreamTarget<T>,
        wake: wake::Address<'d>,
    ) -> Lease<'source, 'd, T, C, O, ID> {
        Lease {
            pending: self.vacant.publish(target, context, Some(wake)),
        }
    }
}
impl<'d, T, C, O, ID: Identity> attempt::Completion<'_, 'd, ID, &Domain<'d, T, C, O, ID>>
where
    T: dope_net::Transport,
{
    pub fn try_settle(
        &self,
        outcome: O,
    ) -> Result<(C, Option<wake::Address<'d>>), (Error<'d, ID>, O)> {
        use o3::base::cell::raw::Phase::{Pending, Reserved, Settled, Vacant};
        use o3::depot::queue::indexed::slab::Conflict::{Index, Phase};
        let key = self.id();
        let (cause, outcome) = match self.source.queue.try_settle(key.handle, outcome) {
            Ok(previous) => return Ok(previous),
            Err(error) => error,
        };
        let conflict = match cause {
            Index(len) => return Err((Error::Index { key, len }, outcome)),
            Phase(Vacant) => Conflict::Vacant(key),
            Phase(Reserved) => Conflict::Busy(key),
            Phase(Pending(epoch)) => Conflict::Pending {
                key,
                current: attempt::Id {
                    handle: key::Handle::from_index(key.index(), epoch),
                },
            },
            Phase(Settled(epoch)) => Conflict::Settled {
                key,
                current: attempt::Id {
                    handle: key::Handle::from_index(key.index(), epoch),
                },
            },
        };
        Err((Error::Slot(conflict), outcome))
    }
}

const _: () = {
    use dope_net::tcp::Tcp;
    type Target = attempt::StreamTarget<Tcp>;
    type Binding<'d> = pool::Key<'d, KeyTag<0>>;
    assert!(size_of::<Node<Target, Binding<'static>>>() == 72);
    assert!(align_of::<Node<Target, Binding<'static>>>() == 8);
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
            == size_of::<Free<'static, 'static, dope_net::tcp::Tcp, KeyTag<0>>>()
                + 2 * size_of::<usize>()
    );
    assert!(
        size_of::<Domain<'static, dope_net::tcp::Tcp, (), ()>>()
            == size_of::<Table<Target, Binding<'static>, attempt::Tag<'static, KeyTag<0>>>>()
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

    fn is_runnable(&self, retry: &timer::Alarm<'d>) -> bool {
        let table = self.queue.table();
        table.has_cancel() || (!table.is_deferred() && table.is_pending() && !retry.is_armed())
    }
}

impl<'d, T: dope_net::Transport, C, O, ID: Identity> attempt::Issue<'d, ID>
    for &Domain<'d, T, C, O, ID>
{
    fn reported(&self, key: attempt::Id<'d, ID>) -> attempt::Completion<'_, 'd, ID, Self::Receipt> {
        attempt::Completion {
            key,
            source: *self,
            owner: PhantomData,
        }
    }
}

impl<'d, T: dope_net::Transport, C, O, ID: Identity> attempt::Control<'d, T, ID>
    for &Domain<'d, T, C, O, ID>
{
    type Discovery = ();
    type Error = AttemptError<'d, ID>;

    fn capacity(&self) -> capacity::Count {
        self.queue.capacity()
    }

    fn is_pending(&self) -> bool {
        self.queue.table().is_pending()
    }
}

impl<'d, T: dope_net::Transport, C, O, ID: Identity> attempt::Retire<'d, T, ID>
    for &Domain<'d, T, C, O, ID>
{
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
        if !self.queue.table().try_accept(key.handle)? {
            return Ok(attempt::Connection::Stale);
        }
        Ok(attempt::Connection::Applied(()))
    }

    fn activation<'source>(
        &'source self,
        key: attempt::Id<'d, ID>,
        _: (),
        address: &'source T::Prepared,
        lifetime: conn::Lifetime<'d, ID>,
        ready: ready::Target<'d>,
    ) -> conn::Activation<'source, 'd, ID, Self::Receipt> {
        conn::Activation::new(
            attempt::Issue::reported(self, key),
            socket::Prepared::view(address),
            lifetime,
            ready,
        )
    }
}
