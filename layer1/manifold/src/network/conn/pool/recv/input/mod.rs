mod marker;
use crate::app::receive::Outcome;
use crate::network::conn::pool::recv::storage;
pub(crate) use marker::Marker;
use o3::buffer::bytes;
use receive::scoped;

use crate::{
    network::conn::pool::recv::storage::tail,
    network::wire::{self, receive},
};

pub struct Borrowed;
pub struct Scoped;
pub struct Retained;

pub trait Mode<W: wire::Spec> {
    type Kind: Kind<W>;
    type Storage: storage::raw::Mode;
}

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
        = Option<scoped::Head<'call, 'w, 'd, W>>
    where
        W: 'w,
        'd: 'w,
        'w: 'call;
    type Completion<'call> = Result<Outcome, scoped::Pending<'call>>;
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
