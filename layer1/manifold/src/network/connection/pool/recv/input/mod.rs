mod dispatch;
mod marker;
pub use dispatch::Dispatch;
pub(crate) use marker::Marker;
use receive::{mode, reserve};
use dope_core::driver::route;
use o3::mem::slot;

use crate::{
    network::connection::pool::recv::storage::tail,
    network::wire::{self, receive},
};

pub struct Borrowed;
pub struct Coupled;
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
    type Kind: Kind<W, Ingress = Self::Ingress>;

    type Ingress: mode::Flag + Dispatch<W>;
    type Receipt: Default;
}

pub type Receipt<W, M> =
    <<<W as wire::Spec>::Receive as receive::Policy<W>>::Publication as receive::publication::Policy>::Receipt<<M as Mode<W>>::Receipt>;

/// Tail storage selected by one input mode.
pub(crate) type Tail<'w, 'd, W, M> = <<M as Mode<W>>::Kind as Kind<W>>::Tail<'w, 'd>;

pub trait Kind<W: wire::Spec>: Marker {
    type Ingress: mode::Flag + Dispatch<W>;

    type Tail<'w, 'd>: tail::Store
    where
        W: 'w,
        'd: 'w;
}

impl<W, M> Mode<W> for M
where
    W: wire::Spec,
    M: Kind<W>,
{
    type Kind = M;
    type Ingress = <M as Kind<W>>::Ingress;
    type Receipt = ();
}

pub trait Replay<W: wire::Spec>: Kind<W> {
    fn split<'a, 'w: 'a, 'd: 'w, T, Tag: route::Tag>(
        resident: &'a mut tail::Slot<'_, T, Tag, Self::Tail<'w, 'd>>,
    ) -> (&'a mut T, &'a mut slot::Storage<receive::Chunk<'w, 'd, W, mode::Disabled>>)
    where W: 'w;
}

impl<W: Execution> Kind<W> for Borrowed {
    type Ingress = W::Borrowed;

    type Tail<'w, 'd>
        = ()
    where
        W: 'w,
        'd: 'w;
}

impl<W: Execution> Kind<W> for Coupled {
    type Ingress = W::Parked;

    type Tail<'w, 'd>
        = ()
    where
        W: 'w,
        'd: 'w;
}

impl<W: Execution> Kind<W> for Scoped {
    type Ingress = W::Parked;

    type Tail<'w, 'd>
        = tail::Queued<'w, 'd, W>
    where
        W: 'w,
        'd: 'w;
}

impl<W: Execution> Replay<W> for Scoped {
    fn split<'a, 'w: 'a, 'd: 'w, T, Tag: route::Tag>(
        resident: &'a mut tail::Slot<'_, T, Tag, Self::Tail<'w, 'd>>,
    ) -> (&'a mut T, &'a mut slot::Storage<receive::Chunk<'w, 'd, W, mode::Disabled>>)
    where W: 'w,
    {
        resident.split()
    }
}

impl<W: Execution> Kind<W> for Retained {
    type Ingress = W::Retained;

    type Tail<'w, 'd>
        = ()
    where
        W: 'w,
        'd: 'w;
}
