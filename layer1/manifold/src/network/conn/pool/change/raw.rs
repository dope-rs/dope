use crate::network::conn::egress::storage;
use dope_core::dope_sys::io::reactor::event::Report;
use std::{
    mem::{ManuallyDrop, MaybeUninit},
    ptr,
};

use crate::network::wire;
use crate::network::wire::{domain, send};
use dope_core::driver::{
    self, life,
    retained::flight,
    route::{
        Identity, lease,
        table::{self, conn},
    },
};
use dope_core::io::{
    fd::{handles, outbound::Reserved},
    socket,
};
use dope_net::Resource;
use dope_net::link::egress::data;
use o3::mem::slot;

use crate::network::conn::{
    egress::reserve::demand,
    pool::{
        self, change, outbound,
        pending::Queue,
        recv::{input, storage::tail},
    },
    slot::types,
};

pub(crate) enum Native<'d> {
    Creating(ptr::NonNull<handles::Creation<'d>>),
    Descriptor(ptr::NonNull<handles::Descriptor<'d>>),
}

impl<'d> Native<'d> {
    /// # Safety
    /// The quiescent retired resident exclusively owns this field; its enclosing engine must not be dropped.
    pub(crate) unsafe fn consume(
        self,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        match self {
            Self::Creating(value) => {
                // SAFETY: the original resident transfers its selected field's
                // destruction right only after native preparation is quiescent.
                let owner = unsafe {
                    slot::raw::Vacant::new(
                        &mut *value.as_ptr().cast::<MaybeUninit<handles::Creation<'d>>>(),
                    )
                    .assume_init()
                };
                handles::Creation::detach(owner);
            }
            Self::Descriptor(value) => {
                // SAFETY: the retired resident owns this initialized descriptor.
                let owner = unsafe {
                    slot::raw::Vacant::new(
                        &mut *value
                            .as_ptr()
                            .cast::<MaybeUninit<handles::Descriptor<'d>>>(),
                    )
                    .assume_init()
                };
                driver.release(owner);
            }
        }
    }
}

pub(crate) struct Storage<
    'd,
    ID: Identity,
    B: data::raw::Payload<'d>,
    K: Copy,
    const IOV: usize,
    D: demand::Mode,
    O,
> {
    capacity: conn::Capacity,
    flights: flight::Need<ID>,
    egress: storage::Storage<'d, ID, B, K, IOV, D, O>,
    pending: Queue<'d, ID>,
}

impl<'d, ID: Identity, B: data::raw::Payload<'d>, K: Copy, const IOV: usize, D: demand::Mode, O>
    Storage<'d, ID, B, K, IOV, D, O>
{
    pub(crate) fn try_new(
        setup: demand::Setup<D>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, Resource>
    where
        O: Default,
    {
        let capacity = setup.capacity();
        let flights = flight::Capacity::connections::<2>(capacity)
            .map_err(dope_net::ConfigError::FlightCapacity)
            .map_err(Resource::Config)?;
        let pending = Queue::try_new(capacity).map_err(Resource::Allocation)?;
        let egress = storage::Storage::try_new(setup, driver).map_err(Resource::Egress)?;
        Ok(Self {
            capacity,
            flights: flight::Need::new(flights),
            egress,
            pending,
        })
    }

    pub(crate) fn prepare<'w, W, S, M, R, C>(
        self,
        retain: domain::Retained,
        bytes: domain::Resident,
        end: R,
        driver: &mut driver::Local<'d>,
    ) -> pool::Admission<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C>
    where
        'd: 'w,
        ID: 'w,
        W: wire::Spec + 'w + 'd,
        M: input::Mode<W>,
        R: change::Prepare<'w, 'd, ID, W>,
    {
        let capacity = self.capacity;
        let slab = tail::Table::<
            ManuallyDrop<types::Entry<'w, 'd, ID, W, S>>,
            ID,
            pool::Tail<'w, 'd, W, M>,
            _,
        >::try_new(capacity)?;
        let receive = driver.receive();
        let limits = domain::Limits::new(capacity, retain, bytes, receive.buffer_len());
        let runtime = end.try_runtime(limits)?;
        let slab =
            slab.try_storage::<pool::Store<W, M>, C>(receive.buffers(), driver.driver_ref())?;
        Ok((
            Prepared {
                slab,
                egress: self.egress,
                runtime,
                pending: self.pending,
            },
            self.flights,
        ))
    }
}

pub(crate) struct Prepared<
    'w,
    'd: 'w,
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    S,
    M: input::Mode<W>,
    B: data::raw::Payload<'d>,
    K: Copy,
    const IOV: usize,
    D: demand::Mode,
    O,
    C,
> {
    slab: pool::Resident<'w, 'd, ID, W, S, M, C>,
    egress: storage::Storage<'d, ID, B, K, IOV, D, O>,
    runtime: W::Runtime<'w, 'd, ID>,
    pending: Queue<'d, ID>,
}

impl<'w, 'd, ID, W, S, M, B, K, const IOV: usize, D, O, C>
    Prepared<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
    B: data::raw::Payload<'d>,
    K: Copy,
    D: demand::Mode,
{
    pub(crate) fn try_outbound<A: socket::Prepared>(
        self,
        flights: flight::Need<ID>,
        files: table::Capacity,
        driver: &mut driver::Local<'d>,
    ) -> Result<outbound::Prepared<'d, ID, A, Self>, Resource> {
        let slots = self.slab.capacity();
        if files.count().get() < slots.count().get() {
            return Err(Resource::Config(
                dope_net::ConfigError::PhysicalBelowLogical {
                    logical: slots,
                    physical: files,
                },
            ));
        }
        Ok(outbound::Prepared {
            addresses: pool::raw::AddressTable::try_new(slots).map_err(Resource::Allocation)?,
            reservation: Reserved::<ID>::try_new(driver, files).map_err(Resource::Descriptor)?,
            flights: driver
                .storage()
                .try_flights(flights)
                .map_err(Resource::Allocation)?
                .slots(),
            prepared: self,
        })
    }

    pub(crate) fn bind(
        mut self,
        route: lease::Claim<'d, ID>,
        flights: flight::raw::Slots<'d, ID>,
    ) -> pool::Connections<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C> {
        self.slab.access().advance_to(route.next_epoch());
        let keys = pool::Keyspace::from_claim(&route);
        let Self {
            slab,
            egress,
            runtime,
            pending,
        } = self;
        pool::Connections {
            keys: route.store(keys),
            flights,
            slab,
            egress,
            runtime,
            pending,
        }
    }
}

pub(crate) unsafe fn drop_state<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w, S>(
    conn: *mut types::Entry<'w, 'd, ID, W, S>,
) {
    unsafe { ptr::drop_in_place(ptr::addr_of_mut!((*conn).state)) };
}

pub(crate) unsafe fn release<
    'w,
    'd: 'w,
    const CLOSED: bool,
    ID: Identity + 'w,
    W: wire::Spec + 'w,
>(
    control: *mut types::Control<'w, 'd, ID, W>,
) -> send::Availability {
    unsafe {
        let send = slot::raw::Vacant::new(
            &mut *ptr::addr_of_mut!((*control).send).cast::<MaybeUninit<W::SendStorage<'w>>>(),
        )
        .assume_init();
        let released = <W::SendStorage<'w> as send::Store>::release(send);
        if CLOSED {
            ptr::drop_in_place(&raw mut (*control).engine.recv);
            ptr::drop_in_place(&raw mut (*control).engine.lifecycle);
            ptr::drop_in_place(&raw mut (*control).engine.active);
            ptr::drop_in_place(&raw mut (*control).engine.discard);
        } else {
            ptr::drop_in_place(&raw mut (*control).engine);
        }
        ptr::drop_in_place(ptr::addr_of_mut!((*control).terminal));
        ptr::drop_in_place(ptr::addr_of_mut!((*control).wire));
        released
    }
}
