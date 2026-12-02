use std::{marker, mem};

use dope_core::{
    driver::route::{self, Identity, table},
    io::socket,
};
use o3::{
    alloc::{self, array},
    depot::{self, capacity, index::Initialized},
};

use crate::network::{connection::slot::types, wire};

pub(crate) struct AddressTable<'d, ID: Identity, A: socket::Prepared> {
    pub(super) slots: array::raw::Block<mem::MaybeUninit<A>, capacity::Count>,
    route: marker::PhantomData<route::Target<'d, ID>>,
}

impl<'d, ID: Identity, A: socket::Prepared> AddressTable<'d, ID, A> {
    pub(crate) fn try_new(capacity: table::Capacity) -> Result<Self, alloc::Error> {
        Ok(Self {
            slots: array::raw::Block::try_new(capacity.count(), ())?,
            route: marker::PhantomData,
        })
    }

    pub(crate) fn prepared<'w, W: wire::Spec + 'w>(
        &self,
        control: &types::Control<'w, 'd, ID, W>,
    ) -> &A
    where
        'd: 'w,
        ID: 'w,
    {
        // The same Links owner retains the live connection and its committed address.
        unsafe {
            depot::raw::Proof::<_, Initialized<()>>::new((self, control.key.index().into_usize()))
        }
        .into()
    }
}
