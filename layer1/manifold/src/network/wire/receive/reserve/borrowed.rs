use crate::network::conn::pool::recv::storage;
use crate::network::conn::{Duplex, event, pool::recv};
use dope_core::driver::route::Identity;
use receive::reserve::Outcome;
use receive::reserve::{Kind, Transaction};

use crate::network::wire::{self, receive};

/// Immediate reservation carrying the connection-owner proof.
pub struct Borrowed;

impl<W: wire::Spec> Kind<W> for Borrowed {
    type Store<M: storage::raw::Mode> = M;
    type Block<'a, 'w, 'd, ID: Identity + 'w>
        = std::convert::Infallible
    where
        W: 'w,
        'd: 'w,
        'w: 'a;
    type Failure<'w>
        = std::convert::Infallible
    where
        W: 'w;
    type Transaction<'a, 'w, 'd, ID: Identity + 'w>
        = Transaction<'a, 'w, ID, W>
    where
        W: 'w,
        'd: 'w,
        'w: 'a;
    fn reserve<'a, 'w, 'd, ID: Identity + 'w>(
        wire: &'a mut W::Connection<'w, ID>,
        _: Option<&'a mut W::SendStorage<'w>>,
        _: &'a mut W::Runtime<'w, 'd, ID>,
    ) -> Outcome<Self::Transaction<'a, 'w, 'd, ID>, Self::Block<'a, 'w, 'd, ID>, Self::Failure<'w>>
    where
        W: 'w,
        'd: 'w,
        'w: 'a,
    {
        Outcome::Ready(Transaction { wire })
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
        block: std::convert::Infallible,
        _: &mut M::Bound<'storage, 'd, C>,
        _: &mut recv::Rearm<'_, 'd, ID>,
        _: &mut Duplex<'d, <W::Receive as receive::Policy<W>>::Discard>,
        _: event::Data<'d, C>,
    ) -> event::ParkRecv
    where
        W: 'w,
        'w: 'a,
    {
        match block {}
    }
}

const _: () = assert!(size_of::<Borrowed>() == 0);
