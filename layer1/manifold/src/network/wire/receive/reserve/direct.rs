use crate::network::conn::pool::recv::storage;
use receive::reserve::Outcome;
use std::convert::Infallible;

use dope_core::driver::route::Identity;
use receive::reserve::Kind;

use crate::network::wire::{self, receive};

/// Zero-storage reservation for receive policies which never backpressure.
pub struct Direct;

impl<W: wire::Spec> Kind<W> for Direct {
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
        = ()
    where
        W: 'w,
        'd: 'w,
        'w: 'a;
    fn reserve<'a, 'w, 'd, ID: Identity + 'w, M: storage::raw::Mode>(
        _: &'a mut W::Connection<'w, ID>,
        _: Option<&'a mut W::SendStorage<'w>>,
        _: &'a mut W::Runtime<'w, 'd, ID>,
    ) -> Outcome<Self::Transaction<'a, 'w, 'd, ID>, Self::Block<'a, 'w, 'd, ID, M>, Self::Failure<'w>>
    where
        W: 'w,
        'd: 'w,
        'w: 'a,
    {
        Outcome::Ready(())
    }
}

const _: () = assert!(size_of::<Direct>() == 0);
