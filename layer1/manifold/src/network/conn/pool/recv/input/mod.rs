mod marker;
use crate::network::{
    conn::pool::recv::storage::{self, tail},
    wire,
};
pub(crate) use marker::Marker;
use o3::buffer::{bytes, resident};

pub trait Mode<W: wire::Spec> {
    type Kind: Kind<W>;
    type Storage: storage::raw::Mode;
}

pub trait Kind<W: wire::Spec>: Marker {
    type Value<'call, 'w, 'd, P: resident::Payer + 'w, I: bytes::TryRetain>
    where
        W: 'w,
        'd: 'w,
        'w: 'call;
    type Completion<'call>;
    type Tail<'w, 'd, P: resident::Payer + 'w>: tail::Store
    where
        W: 'w,
        'd: 'w;
}
