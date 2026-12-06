use crate::network::conn::egress::storage;
use dope_core::dope_sys::io::reactor::event::{Connect, Entry, Report, kind};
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
        self, Identity, lease,
        table::{self, conn},
    },
};
use dope_core::io::{
    fd::{handles, outbound::Reserved},
    socket::{self, option, pending},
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
    setup::{self, Phase, Setup},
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

pub(crate) fn tuned<'d>(
    setup: &mut Setup<'d>,
    done: &Entry<flight::Complete<'d>, kind::Tuning, Result<u32, dope_core::Errno>>,
    closing: bool,
) -> setup::Completion {
    let phase = &raw mut setup.phase;
    if !matches!(setup.phase, Phase::Tuning) {
        return setup::Completion::Stale;
    }
    // SAFETY: the selected phase owns this initialized native field.
    let item = unsafe { &mut *setup.payload.tuning };
    // SAFETY: this exclusive enum loan owns the initialized selected field.
    let item = unsafe {
        slot::raw::Vacant::new(
            &mut *ptr::from_mut(item).cast::<MaybeUninit<pending::raw::Owner<'d, kind::Tuning>>>(),
        )
        .assume_init()
    };
    let (fd, outcome) = match option::Tuning::complete(item, done) {
        Ok(result) => result,
        Err(item) => {
            item.into_uninit();
            return setup::Completion::Stale;
        }
    };
    fd.into_uninit();
    let (tag, result) = match outcome {
        Ok(_) if !closing => (Phase::Connected, setup::Completion::Ready),
        Ok(_) => (Phase::Idle, setup::Completion::Cancelled),
        Err(error) => (Phase::Idle, setup::Completion::Failed(error)),
    };
    // SAFETY: The native union retains its common payload start. complete consumed the
    // flight and permit, leaving only the descriptor prefix initialized.
    unsafe { phase.write(tag) };
    result
}

pub(crate) fn connected<'d>(
    setup: &mut Setup<'d>,
    done: &Entry<flight::Complete<'d>, kind::Connect, Result<(), Connect>>,
) -> setup::Completion<Connect> {
    let phase = &raw mut setup.phase;
    if !matches!(setup.phase, Phase::Connecting) {
        return setup::Completion::Stale;
    }
    // SAFETY: the selected phase owns this initialized native field.
    let item = unsafe { &mut *setup.payload.connecting };
    // SAFETY: this exclusive enum loan owns the initialized selected field.
    let item = unsafe {
        slot::raw::Vacant::new(
            &mut *ptr::from_mut(item)
                .cast::<MaybeUninit<pending::raw::Owner<'d, kind::Connect, ()>>>(),
        )
        .assume_init()
    };
    let (fd, outcome) = match pending::raw::Owner::complete(item, done) {
        Ok(result) => result,
        Err(item) => {
            item.into_uninit();
            return setup::Completion::Stale;
        }
    };
    fd.into_uninit();
    let (tag, result) = match outcome {
        Ok(()) => (Phase::Connected, setup::Completion::Ready),
        Err(error) => (Phase::Idle, setup::Completion::Failed(error)),
    };
    // SAFETY: the native completion left the same descriptor prefix initialized.
    unsafe { phase.write(tag) };
    result
}

pub(crate) fn created<'w, 'd: 'w, ID: Identity + 'w, A: socket::Prepared, W: wire::Spec + 'w>(
    control: &mut types::Control<'w, 'd, ID, W>,
    made: slot::Occupied<'_, handles::CreatedSlot<'d>>,
    token: route::Erased<'d, kind::Socket>,
    opts: &option::Set,
    addr: &A,
    flights: &flight::raw::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
) -> setup::Submission {
    let target = control.key.target();
    let setup = &mut control.engine.establish;
    let phase = &raw mut setup.phase;
    if !matches!(setup.phase, Phase::Creating) {
        return setup::Submission::Pending;
    }
    // SAFETY: the selected phase owns this initialized native field.
    let item = unsafe { &mut *setup.payload.creating };
    // SAFETY: the exclusive Setup loan owns this exact initialized Creation.
    let item = unsafe {
        slot::raw::Vacant::new(
            &mut *ptr::from_mut(item).cast::<MaybeUninit<handles::Creation<'d>>>(),
        )
        .assume_init()
    };
    let fd = match handles::CreatedSlot::join(made, item, token) {
        Ok(fd) => fd,
        Err(item) => {
            item.into_uninit();
            return setup::Submission::Pending;
        }
    };
    // SAFETY: Links installed this address before publishing the resident;
    // its backing remains exclusive until terminal native completion.
    let result = unsafe { flights.try_connect(driver, target, &fd, opts, addr) };
    fd.into_uninit();
    let (tag, result) = match result {
        Ok(flight) => {
            // SAFETY: join left the descriptor in this union. The full payload owns its flight tail.
            unsafe { pending::raw::Owner::install(&mut *(&raw mut setup.payload).cast(), flight) }
                .into_uninit();
            (Phase::Connecting, setup::Submission::Pending)
        }
        Err(cause) => (Phase::Idle, setup::Submission::Failed(cause)),
    };
    // SAFETY: the selected payload has been completely initialized for tag.
    unsafe { phase.write(tag) };
    result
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
            input::Tail<'w, 'd, W, M>,
            _,
        >::try_new(capacity)?;
        let receive = driver.receive();
        let limits = domain::Limits::new(capacity, retain, bytes, receive.buffer_len());
        let runtime = end.try_runtime(limits)?;
        let slab =
            slab.try_storage::<input::Store<W, M>, C>(receive.buffers(), driver.driver_ref())?;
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

impl<'w, 'd: 'w, ID, W, S, M, B, K, const IOV: usize, D, O, C>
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
        let addresses = outbound::AddressTable::try_new(slots).map_err(Resource::Allocation)?;
        let reservation = Reserved::<ID>::try_new(driver, files).map_err(Resource::Descriptor)?;
        let flights = match driver.storage().try_flights(flights) {
            Ok(flights) => flights.slots(),
            Err(error) => {
                drop(addresses);
                return Err(Resource::Allocation(error));
            }
        };
        Ok(outbound::Prepared {
            prepared: self,
            flights,
            reservation,
            addresses,
        })
    }

    /// # Safety
    /// The owning Listener or Links must install lifecycle handling before submission.
    pub(crate) unsafe fn bind(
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
