mod dispatch;
mod marker;
pub use dispatch::Dispatch;
pub(crate) use marker::Marker;
use receive::{mode, reserve};
use dope_core::driver::route;
use o3::{buffer::bytes, mem::slot};
use crate::app::receive::Outcome;

use crate::{
    network::connection::pool::recv::storage::tail,
    network::wire::{self, receive},
};

pub struct Borrowed;
pub struct Scoped;
pub struct Retained;

pub trait Execution: wire::Spec {
    type Borrowed: mode::Flag + Dispatch<Self>;
    type Parked: mode::Flag + Dispatch<Self>;
    type Retained: mode::Flag + Dispatch<Self>;
}

impl<W> Execution for W
where
    W: wire::Spec,
    <<W::Receive as receive::Policy<W>>::Reserve as reserve::Kind<W>>::Wait: Dispatch<W>,
    <<<W::Receive as receive::Policy<W>>::Reserve as reserve::Kind<W>>::Wait as mode::Flag>::Or<
        mode::Parking,
    >: Dispatch<W>,
    <<<<W::Receive as receive::Policy<W>>::Reserve as reserve::Kind<W>>::Wait as mode::Flag>::Or<
        <W::Receive as receive::Policy<W>>::Credit,
    > as mode::Flag>::WithParking: Dispatch<W>,
{
    type Borrowed = <<W::Receive as receive::Policy<W>>::Reserve as reserve::Kind<W>>::Wait;
    type Parked =
        <<<W::Receive as receive::Policy<W>>::Reserve as reserve::Kind<W>>::Wait as mode::Flag>::Or<
            mode::Parking,
        >;
    type Retained =
        <<<<W::Receive as receive::Policy<W>>::Reserve as reserve::Kind<W>>::Wait as mode::Flag>::Or<
            <W::Receive as receive::Policy<W>>::Credit,
        > as mode::Flag>::WithParking;
}

pub trait Mode<W: wire::Spec> {
    type Kind: Kind<W>;
    type Ingress: mode::Flag + Dispatch<W>;
    type Receipt: Default;
}

pub type Receipt<W, M> =
    <<<W as wire::Spec>::Receive as receive::Policy<W>>::Publication as receive::publication::Policy>::Receipt<<M as Mode<W>>::Receipt>;

/// Tail storage selected by one input mode.
pub(crate) type Tail<'w, 'd, W, M> = <<M as Mode<W>>::Kind as Kind<W>>::Tail<'w, 'd>;

pub trait Kind<W: wire::Spec>: Marker {
    type Value<'call, 'w, 'd, I: bytes::TryRetain>
    where
        W: 'w,
        'd: 'w,
        'w: 'call;
    type Completion<'call>;
    type Tail<'w, 'd>: tail::Store
    where
        W: 'w,
        'd: 'w;
}

pub trait Replay<W: wire::Spec>: Kind<W> {
    fn split<'a, 'w: 'a, 'd: 'w, T, Tag: route::Tag>(
        resident: &'a mut tail::Slot<'_, T, Tag, Self::Tail<'w, 'd>>,
    ) -> (&'a mut T, &'a mut slot::Storage<receive::Chunk<'w, 'd, W, mode::Disabled>>)
    where W: 'w;
}

impl<W: wire::Spec> Kind<W> for Borrowed {
    type Value<'call, 'w, 'd, I: bytes::TryRetain> = I
    where
        W: 'w,
        'd: 'w,
        'w: 'call;
    type Completion<'call> = Outcome;
    type Tail<'w, 'd> = ()
    where
        W: 'w,
        'd: 'w;
}

impl<W: wire::Spec> Kind<W> for Scoped {
    type Value<'call, 'w, 'd, I: bytes::TryRetain> =
        receive::scoped::Input<'call, 'w, 'd, W>
    where
        W: 'w,
        'd: 'w,
        'w: 'call;
    type Completion<'call> = Result<Outcome, receive::scoped::Pending<'call>>;
    type Tail<'w, 'd> = tail::Queued<'w, 'd, W>
    where
        W: 'w,
        'd: 'w;
}

impl<W: wire::Spec> Kind<W> for Retained {
    type Value<'call, 'w, 'd, I: bytes::TryRetain> = receive::Chunk<'w, 'd, W>
    where
        W: 'w,
        'd: 'w,
        'w: 'call;
    type Completion<'call> = Outcome;
    type Tail<'w, 'd> = ()
    where
        W: 'w,
        'd: 'w;
}

impl<W: wire::Spec> Replay<W> for Scoped {
    fn split<'a, 'w: 'a, 'd: 'w, T, Tag: route::Tag>(
        resident: &'a mut tail::Slot<'_, T, Tag, Self::Tail<'w, 'd>>,
    ) -> (&'a mut T, &'a mut slot::Storage<receive::Chunk<'w, 'd, W, mode::Disabled>>)
    where W: 'w,
    {
        resident.split()
    }
}
