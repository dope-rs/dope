use std::{marker, mem};

use dope_core::{
    driver::{
        self,
        retained::flight,
        route::{self, Identity, table},
        storage,
    },
    io::{fd::outbound::Reserved, socket},
};
use dope_net::link::egress::data;
use o3::{
    alloc::{self, array},
    depot::{self, capacity, index::Initialized},
};

use crate::network::{
    conn::{
        egress::reserve::demand,
        pool::{self, change, recv::input},
        slot::types,
    },
    wire,
};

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

/// Route-branded outbound slots derived from fully allocated pool storage.
///
/// Construction is fallible; binding a route is a linear, infallible move.
pub(crate) struct Prepared<
    'w,
    'd,
    ID: Identity + 'w,
    T: dope_net::Transport,
    W: wire::Spec + 'w + 'd,
    S,
    M: input::Mode<W>,
    B: data::raw::Payload<'d>,
    K: Copy,
    const IOV: usize,
    D: demand::Mode,
    O,
    F = flight::Need<ID>,
    C = (),
> where
    'd: 'w,
{
    pub(crate) prepared: change::raw::Prepared<'w, 'd, ID, W, S, M, B, K, IOV, D, O, (), C>,
    pub(crate) flights: F,
    pub(crate) reservation: Reserved<'d, ID>,
    pub(crate) addresses: AddressTable<'d, ID, T::Prepared>,
}

impl<
    'w,
    'd,
    ID: Identity + 'w,
    T,
    W,
    S,
    M,
    B: data::raw::Payload<'d>,
    K: Copy,
    const IOV: usize,
    D,
    O,
    C,
> Prepared<'w, 'd, ID, T, W, S, M, B, K, IOV, D, O, flight::Need<ID>, C>
where
    T: dope_net::Transport,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
    D: demand::Mode,
    'd: 'w,
{
    pub(crate) fn try_reserve(
        (base, flights): pool::Admission<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C>,
        files: table::Capacity,
        driver: &driver::Local<'d>,
    ) -> Result<Self, dope_net::Resource> {
        let slots = base.slab.capacity();
        if files.count().get() < slots.count().get() {
            return Err(dope_net::Resource::Config(
                dope_net::ConfigError::PhysicalBelowLogical {
                    logical: slots,
                    physical: files,
                },
            ));
        }
        let addrs = AddressTable::try_new(slots).map_err(dope_net::Resource::Allocation)?;
        let lease =
            Reserved::<ID>::try_new(driver, files).map_err(dope_net::Resource::Descriptor)?;
        Ok(Self {
            prepared: base,
            flights,
            reservation: lease,
            addresses: addrs,
        })
    }

    pub(crate) fn try_flights(
        self,
        store: storage::Context<'_, 'd>,
    ) -> Result<
        Prepared<'w, 'd, ID, T, W, S, M, B, K, IOV, D, O, flight::raw::Slots<'d, ID>, C>,
        dope_net::Resource,
    > {
        let Self {
            prepared,
            flights,
            reservation: lease,
            addresses: addrs,
        } = self;
        let flights = store
            .try_flights(flights)
            .map_err(dope_net::Resource::Allocation)?
            .slots();
        Ok(Prepared {
            prepared,
            flights,
            reservation: lease,
            addresses: addrs,
        })
    }
}
