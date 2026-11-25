use dope_core::driver::{receive::credit, route::Identity};

use crate::network::connection::pool::recv::reserve::Choice;
use crate::network::wire;
use crate::network::wire::receive;
use crate::network::wire::receive::{mode, reserve};
use crate::network::wire::send::Availability;

pub trait Dispatch<W: wire::Spec>: Choice<W> {
    fn release<'w, 'd: 'w, ID: Identity + 'w>(_: Availability, _: &mut W::Runtime<'w, 'd, ID>)
    where W: 'w + 'd {}

    fn release_recv<'w, 'd: 'w, ID: Identity + 'w>(_: &mut W::Runtime<'w, 'd, ID>)
    where W: 'w + 'd {}

    fn credits<'a, 'd, R>(
        _: &'a Self::Storage<'d, R>,
    ) -> Option<&'a credit::Storage<'d>> {
        None
    }

    fn returned<'w, 'd: 'w, ID: Identity + 'w>(_: credit::Wake, _: &mut W::Runtime<'w, 'd, ID>)
    where W: 'w + 'd {}

    fn credit<'s, 'a, 'd: 'a, R: 'a>(
        _: &'s Self::Bound<'a, 'd, R>,
    ) -> Option<credit::Slot<'s, 'd>> {
        None
    }

    fn cancel<'w, 'd: 'w, ID: Identity + 'w, R>(
        _: &Self::Bound<'_, 'd, R>,
        _: &mut W::Runtime<'w, 'd, ID>,
        _: credit::Id<'d, ID>,
    ) where W: 'w + 'd {}
}

impl<W> Dispatch<W> for mode::Disabled
where
    W: wire::Spec,
    <W::Receive as receive::Policy<W>>::Reserve: reserve::Immediate<W>,
{}

impl<W> Dispatch<W> for mode::Parking
where
    W: wire::Spec,
    <W::Receive as receive::Policy<W>>::Reserve: reserve::Immediate<W>,
{}

impl<W> Dispatch<W> for mode::Enabled
where
    W: wire::Spec,
    <W::Receive as receive::Policy<W>>::Reserve: reserve::Immediate<W>,
{
    fn credits<'a, 'd, R>(
        storage: &'a Self::Storage<'d, R>,
    ) -> Option<&'a credit::Storage<'d>> {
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
    fn release<'w, 'd: 'w, ID: Identity + 'w>(space: Availability, run: &mut W::Runtime<'w, 'd, ID>)
    where W: 'w + 'd {
        if space == Availability::Released {
            R::release_send::<ID>(run);
        }
    }

    fn release_recv<'w, 'd: 'w, ID: Identity + 'w>(runtime: &mut W::Runtime<'w, 'd, ID>)
    where W: 'w + 'd {
        R::release_recv::<ID>(runtime);
    }

    fn credits<'a, 'd, C>(
        storage: &'a Self::Storage<'d, C>,
    ) -> Option<&'a credit::Storage<'d>> {
        Some(&storage.credit)
    }

    fn cancel<'w, 'd: 'w, ID: Identity + 'w, C>(
        storage: &Self::Bound<'_, 'd, C>,
        runtime: &mut W::Runtime<'w, 'd, ID>,
        target: credit::Id<'d, ID>,
    ) where W: 'w + 'd {
        if storage.get().is_held() {
            R::cancel(runtime, target);
        }
    }

    fn returned<'w, 'd: 'w, ID: Identity + 'w>(
        wake: credit::Wake,
        runtime: &mut W::Runtime<'w, 'd, ID>,
    ) where W: 'w + 'd {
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
