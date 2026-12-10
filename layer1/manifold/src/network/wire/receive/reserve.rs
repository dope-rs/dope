use std::convert::Infallible;

use crate::network::conn::pool::recv::storage;
use crate::network::conn::{event, pool::recv};
use crate::network::wire::send::Availability;
use dope_core::driver::{
    receive::{Target, credit},
    route::{Identity, table::conn},
    schedule::ready,
};
use o3::depot::queue::tagged::entry;
use o3::mem::slot;
use receive::mode;

use crate::network::wire::{self, receive, terminal};

/// A resource wait which owns the runtime borrow needed to register it.
pub trait Wait<'d, ID: Identity> {
    type Registration: Registration;

    fn register(
        self,
        credit: credit::Pending<'d, ID>,
    ) -> Result<Self::Registration, entry::Error<conn::Capacity>>;
}

/// A provisional resource wait committed after its completion is stored.
pub trait Registration {
    fn commit(self);
}

impl Registration for Infallible {
    fn commit(self) {
        match self {}
    }
}

/// Borrowed resource queues behind a blocking receive policy.
pub trait Resources<'d, ID: Identity> {
    fn wake(self, resource: Resource);
    fn cancel(self, target: credit::Id<'d, ID>);
}

#[derive(Clone, Copy, Debug)]
pub enum Resource {
    Recv,
    Send,
}

impl<'d, ID: Identity> Resources<'d, ID> for Infallible {
    fn wake(self, _: Resource) {
        match self {}
    }

    fn cancel(self, _: credit::Id<'d, ID>) {
        match self {}
    }
}

/// Static reservation shape selected by a receive policy.
pub trait Kind<W: wire::Spec> {
    type Store<M: storage::raw::Mode>: storage::raw::Mode;
    type Transaction<'a, 'w, 'd, ID: Identity + 'w>
    where
        W: 'w,
        'd: 'w,
        'w: 'a;
    type Block<'a, 'w, 'd, ID: Identity + 'w, M: storage::raw::Mode>: Park<'d, ID, Self::Store<M>>
    where
        W: 'w,
        'd: 'w,
        'w: 'a;
    type Failure<'w>: Into<terminal::Error<'w, W>>
    where
        W: 'w;

    fn reserve<'a, 'w, 'd, ID: Identity + 'w, M: storage::raw::Mode>(
        wire: &'a mut W::Connection<'w, ID>,
        send: Option<&'a mut W::SendStorage<'w>>,
        runtime: &'a mut W::Runtime<'w, 'd, ID>,
    ) -> Outcome<Self::Transaction<'a, 'w, 'd, ID>, Self::Block<'a, 'w, 'd, ID, M>, Self::Failure<'w>>
    where
        W: 'w,
        'd: 'w,
        'w: 'a;

    fn resources<'a, 'w, 'd: 'w, ID: Identity + 'w>(
        _: &'a mut W::Runtime<'w, 'd, ID>,
    ) -> Option<impl Resources<'d, ID> + 'a>
    where
        W: 'w,
        'w: 'a,
    {
        None::<Infallible>
    }

    fn release<'w, 'd: 'w, ID: Identity + 'w>(space: Availability, run: &mut W::Runtime<'w, 'd, ID>)
    where
        W: 'w + 'd,
    {
        if space == Availability::Released
            && let Some(waiters) = Self::resources::<ID>(run)
        {
            waiters.wake(Resource::Send);
        }
    }

    fn returned<'w, 'd: 'w, ID: Identity + 'w>(wake: credit::Wake, run: &mut W::Runtime<'w, 'd, ID>)
    where
        W: 'w + 'd,
    {
        if wake == credit::Wake::Returned
            && let Some(waiters) = Self::resources::<ID>(run)
        {
            waiters.wake(Resource::Recv);
        }
    }

    fn cancel<'w, 'd: 'w, ID: Identity + 'w, C, M: storage::raw::Mode>(
        storage: &<Self::Store<M> as storage::raw::Mode>::Bound<'_, 'd, C>,
        run: &mut W::Runtime<'w, 'd, ID>,
        target: credit::Id<'d, ID>,
    ) where
        W: 'w + 'd,
    {
        if let Some(waiters) = Self::resources::<ID>(run)
            && <Self::Store<M> as storage::raw::Mode>::credit(storage)
                .is_some_and(credit::Slot::is_held)
        {
            waiters.cancel(target);
        }
    }
}

/// An immediate reservation lends the connection to the receive policy.
impl<W: wire::Spec> Kind<W> for () {
    type Store<M: storage::raw::Mode> = M;
    type Transaction<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>
        = &'a mut W::Connection<'w, ID>
    where
        W: 'w;
    type Block<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w, M: storage::raw::Mode>
        = Infallible
    where
        W: 'w;
    type Failure<'w>
        = Infallible
    where
        W: 'w;

    fn reserve<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w, M: storage::raw::Mode>(
        wire: &'a mut W::Connection<'w, ID>,
        _: Option<&'a mut W::SendStorage<'w>>,
        _: &'a mut W::Runtime<'w, 'd, ID>,
    ) -> Outcome<&'a mut W::Connection<'w, ID>, Infallible, Infallible>
    where
        W: 'w,
    {
        Outcome::Ready(wire)
    }
}

/// Exact outcome of reserving receive resources.
#[must_use]
pub enum Outcome<T, B, E> {
    /// Owns every resource needed to process the observed receive.
    Ready(T),
    /// Owns the borrow needed to register a recoverable resource wait.
    Blocked(B),
    /// Owns the exact terminal cause; no receive waiter will be registered.
    Failed(E),
}

/// A blocked reservation parks its observed event in the policy-selected storage.
pub trait Park<'d, ID: Identity, M: storage::raw::Mode>: Sized {
    fn park<'s, C: 's, E>(
        self,
        storage: &mut M::Bound<'s, 'd, C>,
        rearm: &mut recv::Rearm<'_, 'd, ID>,
        end: terminal::Both<'_, 'd, E, impl Target<'d>>,
        wake: ready::Target<'d>,
        input: (slot::Occupied<'_, crate::Received<'d>>, C),
    ) -> event::ParkRecv
    where
        'd: 's;
}

impl<'d, ID: Identity, M: storage::raw::Mode> Park<'d, ID, M> for Infallible {
    fn park<'s, C: 's, E>(
        self,
        _: &mut M::Bound<'s, 'd, C>,
        _: &mut recv::Rearm<'_, 'd, ID>,
        _: terminal::Both<'_, 'd, E, impl Target<'d>>,
        _: ready::Target<'d>,
        _: (slot::Occupied<'_, crate::Received<'d>>, C),
    ) -> event::ParkRecv
    where
        'd: 's,
    {
        match self {}
    }
}

pub struct Waiting<B>(pub B);

impl<'d, ID: Identity, B: Wait<'d, ID>> Park<'d, ID, mode::Enabled> for Waiting<B> {
    fn park<'s, C: 's, E>(
        self,
        storage: &mut storage::Loan<'s, 'd, C>,
        rearm: &mut recv::Rearm<'_, 'd, ID>,
        end: terminal::Both<'_, 'd, E, impl Target<'d>>,
        wake: ready::Target<'d>,
        input: (slot::Occupied<'_, crate::Received<'d>>, C),
    ) -> event::ParkRecv
    where
        'd: 's,
    {
        let pending = match <mode::Enabled as storage::raw::Mode>::binding::<ID, C>(storage)
            .arm(rearm.key().target().dispatch(), wake)
        {
            Ok(pending) => pending,
            Err(cause) => return event::ParkRecv::Failed(event::ParkError::Credit(cause)),
        };
        end.recv.pause();
        let cancel = end.recv.has_cancel();
        let entry = match self.0.register(pending) {
            Ok(entry) => entry,
            Err(cause) => return event::ParkRecv::Failed(event::ParkError::Register(cause)),
        };
        let Some(vacant) = storage.events.vacant() else {
            drop(input);
            return event::ParkRecv::Failed(event::ParkError::Full);
        };
        let event = event::Data::new(input.0.into_inner(), input.1);
        vacant
            .insert(event::Completion::Data(event))
            .publish::<true>();
        entry.commit();
        rearm.queue_if(cancel);
        event::ParkRecv::Deferred
    }
}
