use std::marker;

use crate::network::conn::pool::recv::storage;
use crate::network::conn::pool::recv::storage::queue::Write as _;
use crate::network::conn::{Duplex, event, pool::recv};
use crate::network::wire::send::Availability;
use dope_core::driver::{
    receive::credit,
    route::{Identity, KeyTag, table::conn},
};
use o3::depot::queue::tagged::entry;
use receive::mode;

use crate::network::wire::{self, receive, terminal};

mod borrowed;
mod direct;

pub use borrowed::Borrowed;
pub use direct::Direct;

/// A resource wait which owns the runtime borrow needed to register it.
pub trait Wait<'d, ID: Identity, W: wire::Spec> {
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

impl<'d, ID: Identity, W: wire::Spec> Wait<'d, ID, W> for std::convert::Infallible {
    type Registration = Self;

    fn register(self, _: credit::Pending<'d, ID>) -> Result<Self, entry::Error<conn::Capacity>> {
        match self {}
    }
}

impl Registration for std::convert::Infallible {
    fn commit(self) {
        match self {}
    }
}

/// A completed receive reservation transaction.
pub trait Completion {
    fn complete(self);
}

/// Static reservation shape selected by a receive policy.
pub trait Kind<W: wire::Spec> {
    type Store<M: storage::raw::Mode>: storage::raw::Mode;
    type Transaction<'a, 'w, 'd, ID: Identity + 'w>
    where
        W: 'w,
        'd: 'w,
        'w: 'a;
    type Block<'a, 'w, 'd, ID: Identity + 'w>: Wait<'d, ID, W>
    where
        W: 'w,
        'd: 'w,
        'w: 'a;
    type Failure<'w>: Into<terminal::Error<'w, W>>
    where
        W: 'w;

    fn reserve<'a, 'w, 'd, ID: Identity + 'w>(
        wire: &'a mut W::Connection<'w, ID>,
        send: Option<&'a mut W::SendStorage<'w>>,
        runtime: &'a mut W::Runtime<'w, 'd, ID>,
    ) -> Outcome<Self::Transaction<'a, 'w, 'd, ID>, Self::Block<'a, 'w, 'd, ID>, Self::Failure<'w>>
    where
        W: 'w,
        'd: 'w,
        'w: 'a;

    fn wait<
        'a,
        'storage,
        'w,
        'd: 'w + 'storage,
        ID: Identity + 'w,
        C: 'storage,
        M: storage::raw::Mode,
    >(
        block: Self::Block<'a, 'w, 'd, ID>,
        storage: &mut <Self::Store<M> as storage::raw::Mode>::Bound<'storage, 'd, C>,
        rearm: &mut recv::Rearm<'_, 'd, ID>,
        engine: &mut Duplex<'d, <W::Receive as receive::Policy<W>>::Discard>,
        event: event::Data<'d, C>,
    ) -> event::ParkRecv
    where
        W: 'w,
        'w: 'a;

    fn release<'w, 'd: 'w, ID: Identity + 'w>(_: Availability, _: &mut W::Runtime<'w, 'd, ID>)
    where
        W: 'w + 'd,
    {
    }

    fn release_recv<'w, 'd: 'w, ID: Identity + 'w>(_: &mut W::Runtime<'w, 'd, ID>)
    where
        W: 'w + 'd,
    {
    }

    fn returned<'w, 'd: 'w, ID: Identity + 'w>(_: credit::Wake, _: &mut W::Runtime<'w, 'd, ID>)
    where
        W: 'w + 'd,
    {
    }

    fn cancel<'w, 'd: 'w, ID: Identity + 'w, C, M: storage::raw::Mode>(
        _: &<Self::Store<M> as storage::raw::Mode>::Bound<'_, 'd, C>,
        _: &mut W::Runtime<'w, 'd, ID>,
        _: credit::Id<'d, ID>,
    ) where
        W: 'w + 'd,
    {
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

/// Reservation selected only by policies with real resource waiters.
pub trait Try<W: wire::Spec> {
    type Block<'a, 'w, 'd, ID: Identity + 'w>: Wait<'d, ID, W>
    where
        W: 'w,
        'd: 'w,
        'w: 'a;
    type Transaction<'a, 'w, 'd, ID: Identity + 'w>: Completion
    where
        W: 'w,
        'd: 'w,
        'w: 'a;

    /// Returns all provisional resources before reporting failure, leaving
    /// the wire ready for terminal drain with its exact owned cause.
    /// Send storage is unavailable while its native operation is in flight.
    fn try_reserve<'a, 'w, 'd, ID: Identity + 'w>(
        wire: &'a mut W::Connection<'w, ID>,
        send: Option<&'a mut W::SendStorage<'w>>,
        run: &'a mut W::Runtime<'w, 'd, ID>,
    ) -> Outcome<
        Self::Transaction<'a, 'w, 'd, ID>,
        Self::Block<'a, 'w, 'd, ID>,
        terminal::Error<'w, W>,
    >
    where
        W: 'w,
        'd: 'w,
        'w: 'a;

    fn cancel<'w, 'd, ID: Identity + 'w>(
        run: &mut W::Runtime<'w, 'd, ID>,
        target: credit::Id<'d, ID>,
    ) where
        W: 'w,
        'd: 'w;

    fn release_recv<'w, 'd, ID: Identity + 'w>(run: &mut W::Runtime<'w, 'd, ID>)
    where
        W: 'w,
        'd: 'w;

    fn release_send<'w, 'd, ID: Identity + 'w>(run: &mut W::Runtime<'w, 'd, ID>)
    where
        W: 'w,
        'd: 'w;
}

/// Static selection of a recoverable reservation policy.
pub struct Waiting<P>(marker::PhantomData<fn() -> P>);

impl<W, P> Kind<W> for Waiting<P>
where
    W: wire::Spec,
    P: Try<W>,
{
    type Store<M: storage::raw::Mode> = mode::Enabled;
    type Transaction<'a, 'w, 'd, ID: Identity + 'w>
        = P::Transaction<'a, 'w, 'd, ID>
    where
        W: 'w,
        'd: 'w,
        'w: 'a;
    type Block<'a, 'w, 'd, ID: Identity + 'w>
        = P::Block<'a, 'w, 'd, ID>
    where
        W: 'w,
        'd: 'w,
        'w: 'a;
    type Failure<'w>
        = terminal::Error<'w, W>
    where
        W: 'w;

    fn reserve<'a, 'w, 'd, ID: Identity + 'w>(
        wire: &'a mut W::Connection<'w, ID>,
        send: Option<&'a mut W::SendStorage<'w>>,
        runtime: &'a mut W::Runtime<'w, 'd, ID>,
    ) -> Outcome<Self::Transaction<'a, 'w, 'd, ID>, Self::Block<'a, 'w, 'd, ID>, Self::Failure<'w>>
    where
        W: 'w,
        'd: 'w,
        'w: 'a,
    {
        P::try_reserve::<ID>(wire, send, runtime)
    }

    fn wait<
        'a,
        'storage,
        'w,
        'd: 'w + 'storage,
        ID: Identity + 'w,
        C: 'storage,
        M: storage::raw::Mode,
    >(
        block: Self::Block<'a, 'w, 'd, ID>,
        storage: &mut storage::Loan<'storage, 'd, C>,
        rearm: &mut recv::Rearm<'_, 'd, ID>,
        engine: &mut Duplex<'d, <W::Receive as receive::Policy<W>>::Discard>,
        event: event::Data<'d, C>,
    ) -> event::ParkRecv
    where
        W: 'w,
        'w: 'a,
    {
        let pending = match <mode::Enabled as storage::raw::Mode>::binding::<ID, C>(storage).arm(
            rearm.key().target().dispatch(),
            engine.ready_handle().target(),
        ) {
            Ok(pending) => pending,
            Err(cause) => return event::ParkRecv::Failed(event::ParkError::Credit(cause)),
        };
        engine.recv.pause();
        let cancel = engine.recv.has_cancel();
        let registration = match Wait::register(block, pending) {
            Ok(registration) => registration,
            Err(cause) => return event::ParkRecv::Failed(event::ParkError::Register(cause)),
        };
        match storage.prepare_push() {
            Some(vacant) => {
                vacant.append(event::Completion::Data(event));
                Registration::commit(registration);
                if cancel {
                    rearm.queue();
                }
                event::ParkRecv::Deferred
            }
            None => {
                drop(event);
                event::ParkRecv::Failed(event::ParkError::Full)
            }
        }
    }

    fn release<'w, 'd: 'w, ID: Identity + 'w>(
        availability: Availability,
        runtime: &mut W::Runtime<'w, 'd, ID>,
    ) where
        W: 'w + 'd,
    {
        if matches!(availability, Availability::Released) {
            P::release_send::<ID>(runtime);
        }
    }

    fn release_recv<'w, 'd: 'w, ID: Identity + 'w>(runtime: &mut W::Runtime<'w, 'd, ID>)
    where
        W: 'w + 'd,
    {
        P::release_recv::<ID>(runtime);
    }

    fn returned<'w, 'd: 'w, ID: Identity + 'w>(
        wake: credit::Wake,
        runtime: &mut W::Runtime<'w, 'd, ID>,
    ) where
        W: 'w + 'd,
    {
        if matches!(wake, credit::Wake::Returned) {
            P::release_recv::<ID>(runtime);
        }
    }

    fn cancel<'w, 'd: 'w, ID: Identity + 'w, C, M: storage::raw::Mode>(
        storage: &storage::Loan<'_, 'd, C>,
        runtime: &mut W::Runtime<'w, 'd, ID>,
        target: credit::Id<'d, ID>,
    ) where
        W: 'w + 'd,
    {
        if <mode::Enabled as storage::raw::Mode>::binding::<ID, C>(storage).is_held() {
            P::cancel::<ID>(runtime, target);
        }
    }
}

/// Direct receive transaction for one wire identity.
pub struct Guard<ID: Identity, W>(marker::PhantomData<fn() -> (W, ID)>);

impl<ID: Identity, W> Completion for Guard<ID, W> {
    fn complete(self) {
        let Self(marker::PhantomData) = self;
    }
}

/// Owner-bound direct receive transaction for one wire identity.
#[repr(transparent)]
pub struct Transaction<'a, 'w, ID: Identity + 'w, W>
where
    W: wire::Spec + 'w,
    'w: 'a,
{
    wire: &'a mut W::Connection<'w, ID>,
}

impl<'a, 'w, ID: Identity + 'w, W> Transaction<'a, 'w, ID, W>
where
    W: wire::Spec + 'w,
    'w: 'a,
{
    /// Consumes the reservation into its exact borrowed connection.
    pub fn into_wire(self) -> &'a mut W::Connection<'w, ID> {
        self.wire
    }
}

const _: () = assert!(size_of::<Guard<KeyTag<0>, wire::Identity>>() == 0);
const _: () = assert!(
    size_of::<Transaction<'static, 'static, KeyTag<0>, wire::Identity>>()
        == size_of::<&mut wire::Identity>()
);
