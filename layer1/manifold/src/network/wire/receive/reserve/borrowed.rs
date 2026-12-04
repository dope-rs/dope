use crate::network::conn::pool::recv::storage;
use dope_core::driver::route::Identity;
use receive::reserve::Kind;
use receive::reserve::Outcome;
use std::convert::Infallible;

use crate::network::wire::{self, receive};

/// Immediate reservation carrying the connection-owner proof.
pub struct Borrowed;

impl<W: wire::Spec> Kind<W> for Borrowed {
    type Store<M: storage::raw::Mode> = M;
    type Block<'a, 'w, 'd, ID: Identity + 'w, M: storage::raw::Mode>
        = Infallible
    where
        W: 'w,
        'd: 'w,
        'w: 'a;
    type Failure<'w>
        = Infallible
    where
        W: 'w;
    type Transaction<'a, 'w, 'd, ID: Identity + 'w>
        = &'a mut W::Connection<'w, ID>
    where
        W: 'w,
        'd: 'w,
        'w: 'a;
    fn reserve<'a, 'w, 'd, ID: Identity + 'w, M: storage::raw::Mode>(
        wire: &'a mut W::Connection<'w, ID>,
        _: Option<&'a mut W::SendStorage<'w>>,
        _: &'a mut W::Runtime<'w, 'd, ID>,
    ) -> Outcome<Self::Transaction<'a, 'w, 'd, ID>, Self::Block<'a, 'w, 'd, ID, M>, Self::Failure<'w>>
    where
        W: 'w,
        'd: 'w,
        'w: 'a,
    {
        Outcome::Ready(wire)
    }
}

const _: () = assert!(size_of::<Borrowed>() == 0);
