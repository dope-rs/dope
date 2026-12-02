mod marker;
use crate::app::receive::Outcome;
use crate::network::connection::pool::recv::storage;
use dope_core::driver::route;
pub(crate) use marker::Marker;
use o3::{buffer::bytes, mem};
use receive::mode;

use crate::{
    network::connection::pool::recv::storage::tail,
    network::wire::{self, receive},
};

pub struct Borrowed;
pub struct Scoped;
pub struct Retained;

pub trait Mode<W: wire::Spec> {
    type Kind: Kind<W>;
    type Storage: storage::raw::Mode;
}

pub type Ingress<W, M> =
    <receive::Reserve<W> as receive::reserve::Kind<W>>::Store<<M as Mode<W>>::Storage>;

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
    ) -> (
        &'a mut T,
        &'a mut mem::raw::Storage<receive::Chunk<'w, 'd, W, mode::Disabled>>,
    )
    where
        W: 'w;
}

impl<W: wire::Spec> Kind<W> for Borrowed {
    type Value<'call, 'w, 'd, I: bytes::TryRetain>
        = I
    where
        W: 'w,
        'd: 'w,
        'w: 'call;
    type Completion<'call> = Outcome;
    type Tail<'w, 'd>
        = ()
    where
        W: 'w,
        'd: 'w;
}

impl<W: wire::Spec> Kind<W> for Scoped {
    type Value<'call, 'w, 'd, I: bytes::TryRetain>
        = receive::scoped::Input<'call, 'w, 'd, W>
    where
        W: 'w,
        'd: 'w,
        'w: 'call;
    type Completion<'call> = Result<Outcome, receive::scoped::Pending<'call>>;
    type Tail<'w, 'd>
        = tail::Queued<'w, 'd, W>
    where
        W: 'w,
        'd: 'w;
}

impl<W: wire::Spec> Kind<W> for Retained {
    type Value<'call, 'w, 'd, I: bytes::TryRetain>
        = receive::Chunk<'w, 'd, W>
    where
        W: 'w,
        'd: 'w,
        'w: 'call;
    type Completion<'call> = Outcome;
    type Tail<'w, 'd>
        = ()
    where
        W: 'w,
        'd: 'w;
}

impl<W: wire::Spec> Replay<W> for Scoped {
    fn split<'a, 'w: 'a, 'd: 'w, T, Tag: route::Tag>(
        resident: &'a mut tail::Slot<'_, T, Tag, Self::Tail<'w, 'd>>,
    ) -> (
        &'a mut T,
        &'a mut mem::raw::Storage<receive::Chunk<'w, 'd, W, mode::Disabled>>,
    )
    where
        W: 'w,
    {
        resident.split()
    }
}
