use crate::network::Setup;
use crate::network::conn::egress::storage;
use std::{
    mem::{ManuallyDrop, MaybeUninit},
    ptr,
};

use crate::network::wire;
use crate::network::wire::{
    domain,
    receive::{Policy, reserve::Kind as _},
    send,
};
use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::driver::{
    self,
    life::finish::Finish,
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
    setup,
    slot::types,
};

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

    pub(crate) fn prepare<'w, W, S, M, R, C, N: setup::Native<'d>>(
        self,
        retain: domain::Retained,
        bytes: domain::Resident,
        end: R,
        driver: &mut driver::Local<'d>,
    ) -> pool::Admission<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C, N>
    where
        'd: 'w,
        ID: 'w,
        W: wire::Spec + 'w + 'd,
        M: input::Mode<W>,
        R: change::Prepare<'w, 'd, ID, W>,
    {
        let capacity = self.capacity;
        let slab = tail::Table::<
            ManuallyDrop<types::Entry<'w, 'd, ID, W, S, N>>,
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
    N = Setup<'d>,
> {
    slab: pool::Resident<'w, 'd, ID, W, S, M, C, N>,
    egress: storage::Storage<'d, ID, B, K, IOV, D, O>,
    runtime: W::Runtime<'w, 'd, ID>,
    pending: Queue<'d, ID>,
}

impl<'w, 'd, ID, W, S, M, B, K, const IOV: usize, D, O, C, N: setup::Native<'d>>
    Prepared<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C, N>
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
    ) -> Result<outbound::Prepared<'d, ID, A, Self>, Resource>
    where
        N: setup::Native<'d, Fd = handles::Descriptor<'d>>,
    {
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
    ) -> pool::Connections<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C, N> {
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

pub(crate) unsafe fn drop_state<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w, S, N>(
    conn: *mut types::Entry<'w, 'd, ID, W, S, N>,
) {
    unsafe { ptr::drop_in_place(ptr::addr_of_mut!((*conn).state)) };
}

/// # Safety
/// The initialized withdrawn entry and drained receive borrow must belong to the same quiescent connection.
pub(crate) unsafe fn finish<'a, 'b, 'w, 'd: 'w, ID, W, S, M, C: 'b, N: setup::Native<'d>>(
    entry: &'a mut MaybeUninit<ManuallyDrop<types::Entry<'w, 'd, ID, W, S, N>>>,
    recv: pool::Receive<'b, 'd, ID, W, M, C>,
    pending: &Queue<'d, ID>,
    runtime: &mut W::Runtime<'w, 'd, ID>,
    finish: &mut Finish<'_, 'd, impl Report<Event = crate::Reported>>,
) -> slot::Occupied<'a, S>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
{
    let entry = entry
        .as_mut_ptr()
        .cast::<types::Entry<'w, 'd, ID, W, S, N>>();
    // SAFETY: the withdrawn slot owns both initialized fields with disjoint destruction rights.
    let key = recv.rearm.key();
    let (send, close) = unsafe { release::<false, _, _>(&raw mut (*entry).control, key) };
    if let Err(cause) = close {
        finish.close_error(key.target(), cause);
    }
    pending.retire(key);
    drop(recv.storage);
    <W::Receive as Policy<W>>::Reserve::release::<ID>(send, runtime);
    // SAFETY: only the state remains initialized and the returned loan retains its backing.
    unsafe { slot::raw::Vacant::new(&mut *(&raw mut (*entry).state).cast()).assume_init() }
}

/// # Safety
/// The withdrawn row owns an initialized control whose native work has retired.
pub(crate) unsafe fn release<
    'w,
    'd: 'w,
    const NORMAL: bool,
    ID: Identity + 'w,
    W: wire::Spec + 'w,
>(
    control: *mut types::Control<'w, 'd, ID, W, impl setup::Native<'d>>,
    key: pool::Key<'d, ID>,
) -> (send::Availability, Result<(), dope_core::Errno>) {
    unsafe {
        let native = &raw mut (*control).engine.establish;
        let mut close = Ok(());
        if NORMAL {
            close = setup::raw::Release::retire::<true, _>(native, key.target().dispatch());
        }
        let send = slot::raw::Vacant::new(
            &mut *ptr::addr_of_mut!((*control).send).cast::<MaybeUninit<W::SendStorage<'w>>>(),
        )
        .assume_init();
        let released = <W::SendStorage<'w> as send::Store>::release(send);
        ptr::drop_in_place(&raw mut (*control).engine.recv);
        ptr::drop_in_place(&raw mut (*control).engine.lifecycle);
        ptr::drop_in_place(&raw mut (*control).engine.active);
        ptr::drop_in_place(&raw mut (*control).engine.discard);
        if !NORMAL {
            close = setup::raw::Release::retire::<false, _>(native, key.target().dispatch());
        }
        ptr::drop_in_place(ptr::addr_of_mut!((*control).terminal));
        ptr::drop_in_place(ptr::addr_of_mut!((*control).wire));
        (released, close)
    }
}
