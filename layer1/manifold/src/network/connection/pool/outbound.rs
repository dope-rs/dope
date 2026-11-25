use std::{marker, mem};

use dope_core::{
    driver::route::{self, Identity, KeyTag, table},
    io::socket,
};
use o3::{alloc::{self, array}, depot::{self, capacity, index::Initialized}};

use crate::network::{connection::slot::types, wire};

pub(crate) struct AddressTable<'d, ID: Identity, A: socket::Prepared> {
    pub(super) slots: array::Block<mem::MaybeUninit<A>, capacity::Count>,
    route: marker::PhantomData<route::Target<'d, ID>>,
}

pub(crate) struct Stored<'d, ID: Identity> {
    pub(crate) route: marker::PhantomData<route::Target<'d, ID>>,
}

impl<'d, ID: Identity, A: socket::Prepared> AddressTable<'d, ID, A> {
    pub(crate) fn try_new(capacity: table::Capacity) -> Result<Self, alloc::Error> {
        Ok(Self {
            slots: array::Block::try_new(capacity.count(), ())?,
            route: marker::PhantomData,
        })
    }

    pub(crate) fn prepared<'w, W: wire::Spec + 'w, S>(
        &self,
        conn: &types::Connection<'w, 'd, ID, W, S>,
    ) -> &A
    where
        'd: 'w,
        ID: 'w,
    {
        // The same Links owner retains the live connection and its committed address.
        unsafe {
            depot::raw::Proof::<_, Initialized<Stored<'d, ID>>>::new((
                self,
                conn.key.index().into_usize(),
            ))
        }.into()
    }
}

const _: () = assert!(mem::size_of::<Stored<'static, KeyTag<0>>>() == 0);
