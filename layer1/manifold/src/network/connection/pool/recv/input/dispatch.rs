use std::convert::Infallible;

use dope_core::driver::{receive::credit, route::Identity};

use crate::network::connection::{
    event,
    pool::recv::{self, storage, storage::queue::Write as _},
    slot,
};
use crate::network::wire::receive;
use crate::network::wire::receive::{mode, reserve};
use crate::network::wire::send::Availability;
use crate::network::wire::{self, terminal};

pub trait Dispatch<W: wire::Spec>: mode::Flag + storage::raw::Mode {
    type Block<'a, 'w, 'd, ID: Identity + 'w>: reserve::Wait<'d, ID, W>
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
    ) -> reserve::Outcome<
        <<W::Receive as receive::Policy<W>>::Reserve as reserve::Kind<W>>::Transaction<
            'a,
            'w,
            'd,
            ID,
        >,
        Self::Block<'a, 'w, 'd, ID>,
        Self::Failure<'w>,
    >
    where
        W: 'w,
        'd: 'w,
        'w: 'a;

    fn wait<'a, 'storage, 'w, 'd: 'w + 'storage, ID: Identity + 'w, C: 'storage>(
        block: Self::Block<'a, 'w, 'd, ID>,
        storage: &mut Self::Bound<'storage, 'd, C>,
        rearm: &mut recv::Rearm<'_, 'd, ID>,
        engine: &mut slot::Engine<'d, W>,
        event: event::Data<'d, C>,
    ) -> event::ParkRecv
    where
        W: 'w,
        'w: 'a;

    fn binding<'a, 'storage: 'a, 'd: 'storage, ID: Identity, C: 'storage>(
        storage: &'a Self::Bound<'storage, 'd, C>,
    ) -> Self::Binding<'a, 'd, ID>;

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

    fn credits<'a, 'd, R>(_: &'a Self::Storage<'d, R>) -> Option<&'a credit::Storage<'d>> {
        None
    }

    fn returned<'w, 'd: 'w, ID: Identity + 'w>(_: credit::Wake, _: &mut W::Runtime<'w, 'd, ID>)
    where
        W: 'w + 'd,
    {
    }

    fn credit<'s, 'a, 'd: 'a, R: 'a>(
        _: &'s Self::Bound<'a, 'd, R>,
    ) -> Option<credit::Slot<'s, 'd>> {
        None
    }

    fn cancel<'w, 'd: 'w, ID: Identity + 'w, R>(
        _: &Self::Bound<'_, 'd, R>,
        _: &mut W::Runtime<'w, 'd, ID>,
        _: credit::Id<'d, ID>,
    ) where
        W: 'w + 'd,
    {
    }
}

impl<W> Dispatch<W> for mode::Disabled
where
    W: wire::Spec,
    <W::Receive as receive::Policy<W>>::Reserve: reserve::Immediate<W>,
{
    type Block<'a, 'w, 'd, ID: Identity + 'w>
        = Infallible
    where
        W: 'w,
        'd: 'w,
        'w: 'a;
    type Failure<'w>
        = Infallible
    where
        W: 'w;

    fn binding<'a, 'storage: 'a, 'd: 'storage, ID: Identity, C: 'storage>(
        _: &'a Self::Bound<'storage, 'd, C>,
    ) -> Self::Binding<'a, 'd, ID> {
        mode::Direct::NEW
    }

    fn reserve<'a, 'w, 'd, ID: Identity + 'w>(
        wire: &'a mut W::Connection<'w, ID>,
        _: Option<&'a mut W::SendStorage<'w>>,
        runtime: &'a mut W::Runtime<'w, 'd, ID>,
    ) -> reserve::Outcome<
        <<W::Receive as receive::Policy<W>>::Reserve as reserve::Kind<W>>::Transaction<
            'a,
            'w,
            'd,
            ID,
        >,
        Infallible,
        Infallible,
    >
    where
        W: 'w,
        'd: 'w,
        'w: 'a,
    {
        reserve::Outcome::Ready(
            <<W::Receive as receive::Policy<W>>::Reserve as reserve::Immediate<W>>::reserve(
                wire, runtime,
            ),
        )
    }

    fn wait<'a, 'storage, 'w, 'd: 'w + 'storage, ID: Identity + 'w, C: 'storage>(
        block: Infallible,
        _: &mut Self::Bound<'storage, 'd, C>,
        _: &mut recv::Rearm<'_, 'd, ID>,
        _: &mut slot::Engine<'d, W>,
        _: event::Data<'d, C>,
    ) -> event::ParkRecv
    where
        W: 'w,
        'w: 'a,
    {
        match block {}
    }
}

impl<W> Dispatch<W> for mode::Parking
where
    W: wire::Spec,
    <W::Receive as receive::Policy<W>>::Reserve: reserve::Immediate<W>,
{
    type Block<'a, 'w, 'd, ID: Identity + 'w>
        = Infallible
    where
        W: 'w,
        'd: 'w,
        'w: 'a;
    type Failure<'w>
        = Infallible
    where
        W: 'w;

    fn binding<'a, 'storage: 'a, 'd: 'storage, ID: Identity, C: 'storage>(
        _: &'a Self::Bound<'storage, 'd, C>,
    ) -> Self::Binding<'a, 'd, ID> {
        mode::Direct::NEW
    }

    fn reserve<'a, 'w, 'd, ID: Identity + 'w>(
        wire: &'a mut W::Connection<'w, ID>,
        _: Option<&'a mut W::SendStorage<'w>>,
        runtime: &'a mut W::Runtime<'w, 'd, ID>,
    ) -> reserve::Outcome<
        <<W::Receive as receive::Policy<W>>::Reserve as reserve::Kind<W>>::Transaction<
            'a,
            'w,
            'd,
            ID,
        >,
        Infallible,
        Infallible,
    >
    where
        W: 'w,
        'd: 'w,
        'w: 'a,
    {
        reserve::Outcome::Ready(
            <<W::Receive as receive::Policy<W>>::Reserve as reserve::Immediate<W>>::reserve(
                wire, runtime,
            ),
        )
    }

    fn wait<'a, 'storage, 'w, 'd: 'w + 'storage, ID: Identity + 'w, C: 'storage>(
        block: Infallible,
        _: &mut Self::Bound<'storage, 'd, C>,
        _: &mut recv::Rearm<'_, 'd, ID>,
        _: &mut slot::Engine<'d, W>,
        _: event::Data<'d, C>,
    ) -> event::ParkRecv
    where
        W: 'w,
        'w: 'a,
    {
        match block {}
    }
}

impl<W> Dispatch<W> for mode::Enabled
where
    W: wire::Spec,
    <W::Receive as receive::Policy<W>>::Reserve: reserve::Immediate<W>,
{
    type Block<'a, 'w, 'd, ID: Identity + 'w>
        = Infallible
    where
        W: 'w,
        'd: 'w,
        'w: 'a;
    type Failure<'w>
        = Infallible
    where
        W: 'w;

    fn binding<'a, 'storage: 'a, 'd: 'storage, ID: Identity, C: 'storage>(
        storage: &'a Self::Bound<'storage, 'd, C>,
    ) -> Self::Binding<'a, 'd, ID> {
        storage.get()
    }

    fn reserve<'a, 'w, 'd, ID: Identity + 'w>(
        wire: &'a mut W::Connection<'w, ID>,
        _: Option<&'a mut W::SendStorage<'w>>,
        runtime: &'a mut W::Runtime<'w, 'd, ID>,
    ) -> reserve::Outcome<
        <<W::Receive as receive::Policy<W>>::Reserve as reserve::Kind<W>>::Transaction<
            'a,
            'w,
            'd,
            ID,
        >,
        Infallible,
        Infallible,
    >
    where
        W: 'w,
        'd: 'w,
        'w: 'a,
    {
        reserve::Outcome::Ready(
            <<W::Receive as receive::Policy<W>>::Reserve as reserve::Immediate<W>>::reserve(
                wire, runtime,
            ),
        )
    }

    fn wait<'a, 'storage, 'w, 'd: 'w + 'storage, ID: Identity + 'w, C: 'storage>(
        block: Infallible,
        _: &mut Self::Bound<'storage, 'd, C>,
        _: &mut recv::Rearm<'_, 'd, ID>,
        _: &mut slot::Engine<'d, W>,
        _: event::Data<'d, C>,
    ) -> event::ParkRecv
    where
        W: 'w,
        'w: 'a,
    {
        match block {}
    }

    fn credits<'a, 'd, R>(storage: &'a Self::Storage<'d, R>) -> Option<&'a credit::Storage<'d>> {
        Some(&storage.credit)
    }

    fn credit<'s, 'a, 'd: 'a, R: 'a>(
        storage: &'s Self::Bound<'a, 'd, R>,
    ) -> Option<credit::Slot<'s, 'd>> {
        Some(storage.get())
    }
}

impl<W, R> Dispatch<W> for mode::Waiting<R>
where
    W: wire::Spec,
    R: reserve::Try<W>,
    W::Receive: receive::Policy<W, Reserve = reserve::Waiting<R>>,
{
    type Block<'a, 'w, 'd, ID: Identity + 'w>
        = R::Block<'a, 'w, 'd, ID>
    where
        W: 'w,
        'd: 'w,
        'w: 'a;
    type Failure<'w>
        = terminal::Error<'w, W>
    where
        W: 'w;

    fn binding<'a, 'storage: 'a, 'd: 'storage, ID: Identity, C: 'storage>(
        storage: &'a Self::Bound<'storage, 'd, C>,
    ) -> Self::Binding<'a, 'd, ID> {
        storage.get()
    }

    fn reserve<'a, 'w, 'd, ID: Identity + 'w>(
        wire: &'a mut W::Connection<'w, ID>,
        send: Option<&'a mut W::SendStorage<'w>>,
        runtime: &'a mut W::Runtime<'w, 'd, ID>,
    ) -> reserve::Outcome<
        R::Transaction<'a, 'w, 'd, ID>,
        R::Block<'a, 'w, 'd, ID>,
        terminal::Error<'w, W>,
    >
    where
        W: 'w,
        'd: 'w,
        'w: 'a,
    {
        R::try_reserve(wire, send, runtime)
    }

    fn wait<'a, 'storage, 'w, 'd: 'w + 'storage, ID: Identity + 'w, C: 'storage>(
        block: R::Block<'a, 'w, 'd, ID>,
        storage: &mut Self::Bound<'storage, 'd, C>,
        rearm: &mut recv::Rearm<'_, 'd, ID>,
        engine: &mut slot::Engine<'d, W>,
        event: event::Data<'d, C>,
    ) -> event::ParkRecv
    where
        W: 'w,
        'w: 'a,
    {
        let pending = match storage.get().arm(
            rearm.key().target().dispatch(),
            engine.ready_handle().target(),
        ) {
            Ok(pending) => pending,
            Err(cause) => return event::ParkRecv::Failed(event::ParkError::Credit(cause)),
        };
        engine.operations.recv.pause();
        let cancel = engine.operations.recv.has_cancel();
        let registration = match reserve::Wait::register(block, pending) {
            Ok(registration) => registration,
            Err(cause) => return event::ParkRecv::Failed(event::ParkError::Register(cause)),
        };
        match storage.prepare_push() {
            Some(vacant) => {
                vacant.append(event::Completion::Data(event));
                reserve::Registration::commit(registration);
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

    fn release<'w, 'd: 'w, ID: Identity + 'w>(space: Availability, run: &mut W::Runtime<'w, 'd, ID>)
    where
        W: 'w + 'd,
    {
        if space == Availability::Released {
            R::release_send::<ID>(run);
        }
    }

    fn release_recv<'w, 'd: 'w, ID: Identity + 'w>(runtime: &mut W::Runtime<'w, 'd, ID>)
    where
        W: 'w + 'd,
    {
        R::release_recv::<ID>(runtime);
    }

    fn credits<'a, 'd, C>(storage: &'a Self::Storage<'d, C>) -> Option<&'a credit::Storage<'d>> {
        Some(&storage.credit)
    }

    fn cancel<'w, 'd: 'w, ID: Identity + 'w, C>(
        storage: &Self::Bound<'_, 'd, C>,
        runtime: &mut W::Runtime<'w, 'd, ID>,
        target: credit::Id<'d, ID>,
    ) where
        W: 'w + 'd,
    {
        if storage.get().is_held() {
            R::cancel(runtime, target);
        }
    }

    fn returned<'w, 'd: 'w, ID: Identity + 'w>(
        wake: credit::Wake,
        runtime: &mut W::Runtime<'w, 'd, ID>,
    ) where
        W: 'w + 'd,
    {
        if matches!(wake, credit::Wake::Returned) {
            R::release_recv(runtime);
        }
    }

    fn credit<'s, 'a, 'd: 'a, C: 'a>(
        storage: &'s Self::Bound<'a, 'd, C>,
    ) -> Option<credit::Slot<'s, 'd>> {
        Some(storage.get())
    }
}
