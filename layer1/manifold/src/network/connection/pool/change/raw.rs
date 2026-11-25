use std::{mem::{ManuallyDrop, MaybeUninit}, ptr};

use dope_core::driver::{
    self, retained::flight,
    route::{Identity, lease, table::conn},
};
use dope_net::link::egress::data;
use crate::network::wire;
use crate::network::wire::{domain, send};
use o3::mem::slot;
use dope_net::Resource;

use crate::network::connection::{
    egress::{self, reserve::demand},
    pool::{
        self, change, pending,
        recv::{self, input, storage::tail},
    },
    slot::types,
};

pub(crate) struct Storage<'d, ID: Identity, B: data::raw::Payload<'d>,
    K: Copy, const IOV: usize, D: demand::Mode>
{
    capacity: conn::Capacity,
    flights: flight::Need<ID>,
    egress: egress::Storage<'d, ID, B, K, IOV, D>,
    pending: pending::Queue<'d, ID>,
}

impl<'d, ID: Identity, B: data::raw::Payload<'d>, K: Copy,
    const IOV: usize, D: demand::Mode> Storage<'d, ID, B, K, IOV, D>
{
    pub(crate) fn try_new(
        setup: demand::Setup<D>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<Self, Resource> {
        let capacity = setup.capacity();
        let flights = flight::Capacity::connections::<2>(capacity)
            .map_err(dope_net::ConfigError::FlightCapacity)
            .map_err(Resource::Config)?;
        let pending = pending::Queue::try_new(capacity).map_err(Resource::Allocation)?;
        let egress = egress::Storage::try_new(setup, driver).map_err(Resource::Egress)?;
        Ok(Self { capacity, flights: flight::Need::new(flights), egress, pending })
    }

    pub(crate) fn prepare<'w, W, S, M, R>(
        self,
        retain: domain::Retained,
        bytes: domain::Resident,
        end: R,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<Admission<'w, 'd, ID, W, S, M, B, K, IOV, D>, Resource>
    where
        'd: 'w,
        ID: 'w,
        W: wire::Spec + 'w + 'd,
        M: input::Mode<W>,
        R: change::Prepare<'w, 'd, ID, W>,
    {
        let capacity = self.capacity;
        let slab = tail::Table::<
            ManuallyDrop<types::Connection<'w, 'd, ID, W, S>>,
            ID, input::Tail<'w, 'd, W, M>, _,
        >::try_new(capacity)?;
        let receive = driver.receive();
        let limits = domain::Limits::new(capacity, retain, bytes, receive.buffer_len());
        let runtime = end.try_runtime(limits)?;
        let slab = slab.try_storage::<M::Ingress, input::Receipt<W, M>>(
            receive.buffers(), driver.driver_ref(),
        )?;
        Ok((
            Prepared { flights: (), slab, egress: self.egress, runtime, pending: self.pending },
            self.flights,
        ))
    }
}

pub(crate) struct Prepared<
    'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w + 'd, S,
    M: input::Mode<W>, B: data::raw::Payload<'d>, K: Copy,
    const IOV: usize, D: demand::Mode, F = flight::Slots<'d, ID>,
> {
    pub(crate) flights: F,
    pub(crate) slab: Resident<'w, 'd, ID, W, S, M>,
    pub(crate) egress: egress::Storage<'d, ID, B, K, IOV, D>,
    pub(crate) runtime: W::Runtime<'w, 'd, ID>,
    pub(crate) pending: pending::Queue<'d, ID>,
}

impl<'w, 'd: 'w, ID, W, S, M, B, K, const IOV: usize, D>
    Prepared<'w, 'd, ID, W, S, M, B, K, IOV, D, ()>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
    B: data::raw::Payload<'d>,
    K: Copy,
    D: demand::Mode,
{
    pub(crate) fn commit(self, flights: flight::Slots<'d, ID>)
        -> Prepared<'w, 'd, ID, W, S, M, B, K, IOV, D>
    {
        let Self { flights: (), slab, egress, runtime, pending } = self;
        Prepared { flights, slab, egress, runtime, pending }
    }
}

impl<'w, 'd: 'w, ID, W, S, M, B, K, const IOV: usize, D>
    Prepared<'w, 'd, ID, W, S, M, B, K, IOV, D>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
    B: data::raw::Payload<'d>,
    K: Copy,
    D: demand::Mode,
{
    // The actual owning Listener/Links installs lifecycle handling before it can submit.
    pub(crate) unsafe fn bind(mut self, route: lease::Claim<'d, ID>)
        -> pool::Connections<'w, 'd, ID, W, S, M, B, K, IOV, D>
    {
        self.slab.access().advance_to(route.next_generation());
        let keys = pool::Keyspace::from_claim(&route);
        let Self { flights, slab, egress, runtime, pending } = self;
        pool::Connections { keys: route.store(keys), flights, slab, egress, runtime, pending }
    }
}

pub(crate) type Resident<'w, 'd, ID, W, S, M> = tail::Table<
    ManuallyDrop<types::Connection<'w, 'd, ID, W, S>>,
    ID,
    input::Tail<'w, 'd, W, M>,
    recv::State<'d, <M as input::Mode<W>>::Ingress, input::Receipt<W, M>>,
>;

pub(crate) unsafe fn drop_state<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w, S>(
    connection: *mut types::Connection<'w, 'd, ID, W, S>,
) {
    unsafe { ptr::drop_in_place(ptr::addr_of_mut!((*connection).state)) };
}

pub(crate) unsafe fn release<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w, S>(
    connection: *mut types::Connection<'w, 'd, ID, W, S>,
) -> send::Availability {
    unsafe {
        let control = ptr::addr_of_mut!((*connection).control);
        let send = slot::Vacant::new(
            &mut *ptr::addr_of_mut!((*control).send).cast::<MaybeUninit<W::SendStorage<'w>>>(),
        ).assume_init();
        let released = <W::SendStorage<'w> as send::Store>::release(send);
        ptr::drop_in_place(ptr::addr_of_mut!((*control).engine));
        ptr::drop_in_place(ptr::addr_of_mut!((*control).terminal));
        ptr::drop_in_place(ptr::addr_of_mut!((*control).wire));
        released
    }
}


pub(crate) type Admission<'w, 'd, ID, W, S, M, B, K, const IOV: usize, D> = (
    Prepared<'w, 'd, ID, W, S, M, B, K, IOV, D, ()>,
    flight::Need<ID>,
);
