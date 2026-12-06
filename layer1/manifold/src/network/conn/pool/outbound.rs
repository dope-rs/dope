use std::{marker, mem};

use dope_core::{
    driver::{
        retained::flight,
        route::{self, Identity, table},
    },
    io::{fd::outbound::Reserved, socket},
};
use o3::{
    alloc::{self, array},
    depot::{self, capacity, index::Initialized},
};

use crate::network::{conn::slot::types, wire};

pub(crate) struct AddressTable<'d, ID: Identity, A: socket::Prepared> {
    pub(super) slots: array::raw::Block<mem::MaybeUninit<A>, capacity::Count>,
    route: marker::PhantomData<route::Target<'d, ID>>,
}

impl<'d, ID: Identity, A: socket::Prepared> AddressTable<'d, ID, A> {
    pub(super) fn try_new(capacity: table::Capacity) -> Result<Self, alloc::Error> {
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
        use o3::depot::raw::Proof;
        // SAFETY: the same Links owner retains the live connection and its committed address.
        unsafe { Proof::<_, Initialized<()>>::new((self, control.key.index().into_usize())) }.into()
    }
}

// SAFETY: the retained source owns the exact allocated address cell and its exclusive loan.
unsafe impl<'a, 'd, ID: Identity, A: socket::Prepared> depot::raw::Project<usize>
    for &'a mut AddressTable<'d, ID, A>
{
    type Output = &'a mut mem::MaybeUninit<A>;

    unsafe fn project(self, index: usize) -> Self::Output {
        // SAFETY: the connection vacancy admits this paired immutable physical extent.
        unsafe { self.slots.get_unchecked_mut(index) }
    }
}

// SAFETY: Stored retains this exact address's initialization before connection publication.
unsafe impl<'a, 'd, ID: Identity, A: socket::Prepared> depot::raw::Project<usize, ()>
    for &'a AddressTable<'d, ID, A>
{
    type Output = &'a A;

    unsafe fn project(self, index: usize) -> Self::Output {
        // SAFETY: the published connection retains this initialized address, and
        // this original table loan excludes recycling the paired physical lane.
        unsafe { self.slots.get_unchecked(index).assume_init_ref() }
    }
}

pub(crate) struct Prepared<'d, ID: Identity, A: socket::Prepared, S> {
    pub(crate) prepared: S,
    pub(crate) flights: flight::raw::Slots<'d, ID>,
    pub(crate) reservation: Reserved<'d, ID>,
    pub(crate) addresses: AddressTable<'d, ID, A>,
}
