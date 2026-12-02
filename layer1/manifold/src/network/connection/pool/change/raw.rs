use std::{
    mem::{ManuallyDrop, MaybeUninit},
    ptr,
};

use crate::network::wire;
use crate::network::wire::{domain, send};
use dope_core::driver::{
    self,
    retained::flight::{self, cancel},
    route::{self, Identity, kind, lease, table::conn},
    schedule::ready,
};
use dope_core::io::{
    event::net::{connect, tuning},
    fd::handles,
    socket::{self, option, pending as native},
};
use dope_net::Resource;
use dope_net::link::egress::data;
use o3::mem::slot;

use crate::network::connection::{
    duplex::state,
    egress::{self, reserve::demand},
    pool::{
        self, change, pending,
        recv::{self, input, storage::tail},
    },
    setup::{self, Payload, Phase, Setup},
    slot::types,
};

impl<'d> Setup<'d> {
    pub(crate) fn creating(value: handles::Creation<'d>) -> Self {
        Self {
            phase: Phase::Creating,
            payload: Payload {
                creating: ManuallyDrop::new(value),
            },
        }
    }

    pub(crate) fn idle(value: handles::Descriptor<'d>) -> Self {
        Self {
            phase: Phase::Idle,
            payload: Payload {
                descriptor: ManuallyDrop::new(value),
            },
        }
    }

    pub(crate) fn tuning(value: native::Tuning<'d>) -> Self {
        Self {
            phase: Phase::Tuning,
            payload: Payload {
                tuning: ManuallyDrop::new(value),
            },
        }
    }

    pub(crate) fn connected(value: handles::Descriptor<'d>) -> Self {
        Self {
            phase: Phase::Connected,
            payload: Payload {
                descriptor: ManuallyDrop::new(value),
            },
        }
    }

    pub(crate) fn fd(&self) -> Option<&handles::Descriptor<'d>> {
        // SAFETY: the owning phase names exactly one initialized native field.
        unsafe {
            match self.phase {
                Phase::Creating => None,
                Phase::Idle | Phase::Connected => Some(&self.payload.descriptor),
                Phase::Tuning => Some(self.payload.tuning.fd()),
                Phase::Connecting => Some(self.payload.connecting.fd()),
            }
        }
    }

    pub(crate) fn ready_handle(&self) -> ready::Handle<'d> {
        // SAFETY: every phase retains its native lease until its consuming transition.
        unsafe {
            match self.phase {
                Phase::Creating => self.payload.creating.ready_handle(),
                Phase::Idle | Phase::Connected => self.payload.descriptor.ready_handle(),
                Phase::Tuning => self.payload.tuning.fd().ready_handle(),
                Phase::Connecting => self.payload.connecting.fd().ready_handle(),
            }
        }
    }

    pub(crate) fn terminal(
        &mut self,
    ) -> Option<(Native<'d>, ready::Handle<'d>, change::close::Kind)> {
        // SAFETY: actual phase selection lends the original initialized field.
        // The native witness transfers no destruction until resident retirement.
        unsafe {
            Some(match self.phase {
                Phase::Creating => {
                    let value = &mut *self.payload.creating;
                    (
                        Native::Creating(ptr::NonNull::from(&mut *value)),
                        value.ready_handle(),
                        change::close::Kind::Opening,
                    )
                }
                Phase::Idle => {
                    let value = &mut *self.payload.descriptor;
                    (
                        Native::Descriptor(ptr::NonNull::from(&mut *value)),
                        value.ready_handle(),
                        change::close::Kind::Opening,
                    )
                }
                Phase::Connected => {
                    let value = &mut *self.payload.descriptor;
                    (
                        Native::Descriptor(ptr::NonNull::from(&mut *value)),
                        value.ready_handle(),
                        change::close::Kind::Connected,
                    )
                }
                Phase::Tuning | Phase::Connecting => return None,
            })
        }
    }

    pub(crate) fn cancel(
        &mut self,
        close: &mut state::Close,
        driver: &mut driver::Local<'d>,
    ) -> setup::Cancellation {
        // SAFETY: pending phases retain the exact native cancellation owner.
        let result = unsafe {
            match self.phase {
                Phase::Tuning if close.can_cancel() => (&mut *self.payload.tuning)
                    .try_cancel(driver)
                    .map_err(cancel::Error::Full),
                Phase::Connecting if close.can_cancel() => {
                    (&mut *self.payload.connecting).try_cancel(driver)
                }
                Phase::Tuning | Phase::Connecting => return setup::Cancellation::Pending,
                Phase::Creating | Phase::Idle | Phase::Connected => {
                    return setup::Cancellation::Ready;
                }
            }
        };
        match result {
            Ok(()) => {
                close.mark_cancel();
                setup::Cancellation::Pending
            }
            Err(cancel::Error::Full(_)) => setup::Cancellation::Retry,
            Err(cancel::Error::Rejected(cause)) => match cause {
                #[cfg(target_os = "macos")]
                cause => {
                    close.deny_cancel();
                    setup::Cancellation::Rejected(cause)
                }
            },
        }
    }

    pub(in crate::network::connection) fn established(&self) -> Option<&handles::Descriptor<'d>> {
        match self.phase {
            // SAFETY: Connected retains this initialized descriptor prefix.
            Phase::Connected => Some(unsafe { &self.payload.descriptor }),
            Phase::Creating | Phase::Idle | Phase::Tuning | Phase::Connecting => None,
        }
    }
}

impl Drop for Setup<'_> {
    fn drop(&mut self) {
        // SAFETY: normal destruction consumes exactly the phase's initialized field.
        // Field-wise terminal retirement consumes Setup itself without this Drop.
        unsafe {
            match self.phase {
                Phase::Creating => ManuallyDrop::drop(&mut self.payload.creating),
                Phase::Idle | Phase::Connected => ManuallyDrop::drop(&mut self.payload.descriptor),
                Phase::Tuning => ManuallyDrop::drop(&mut self.payload.tuning),
                Phase::Connecting => ManuallyDrop::drop(&mut self.payload.connecting),
            }
        }
    }
}

pub(crate) enum Native<'d> {
    Creating(ptr::NonNull<handles::Creation<'d>>),
    Descriptor(ptr::NonNull<handles::Descriptor<'d>>),
}

impl<'d> Native<'d> {
    // The retired resident owns the selected unchanged field and has no
    // surviving borrow. Its enclosing engine must not be dropped afterwards.
    pub(crate) unsafe fn consume(
        self,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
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
                handles::Descriptor::close(owner, driver);
            }
        }
    }
}

pub(crate) fn tuned<'d>(
    setup: &mut Setup<'d>,
    done: &tuning::Completion<'d>,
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
        slot::raw::Vacant::new(&mut *ptr::from_mut(item).cast::<MaybeUninit<native::Tuning<'d>>>())
            .assume_init()
    };
    let (fd, outcome) = match native::Tuning::<()>::complete(item, done) {
        Ok(result) => result,
        Err(item) => {
            drop(item.into_uninit());
            return setup::Completion::Stale;
        }
    };
    drop(fd.into_uninit());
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
    done: &connect::Completion<'d>,
) -> setup::Completion<connect::Error> {
    let phase = &raw mut setup.phase;
    if !matches!(setup.phase, Phase::Connecting) {
        return setup::Completion::Stale;
    }
    // SAFETY: the selected phase owns this initialized native field.
    let item = unsafe { &mut *setup.payload.connecting };
    // SAFETY: this exclusive enum loan owns the initialized selected field.
    let item = unsafe {
        slot::raw::Vacant::new(&mut *ptr::from_mut(item).cast::<MaybeUninit<native::Connection<'d>>>())
            .assume_init()
    };
    let (fd, outcome) = match native::Connection::complete(item, done) {
        Ok(result) => result,
        Err(item) => {
            drop(item.into_uninit());
            return setup::Completion::Stale;
        }
    };
    drop(fd.into_uninit());
    let (tag, result) = match outcome {
        Ok(()) => (Phase::Connected, setup::Completion::Ready),
        Err(error) => (Phase::Idle, setup::Completion::Failed(error)),
    };
    // SAFETY: the native completion left the same descriptor prefix initialized.
    unsafe { phase.write(tag) };
    result
}

pub(crate) fn created<'d, ID: Identity, A: socket::Prepared>(
    setup: &mut Setup<'d>,
    made: slot::Occupied<'_, handles::CreatedSlot<'d>>,
    token: route::Erased<'d, kind::Socket>,
    opts: &option::Set,
    addr: &A,
    target: route::Target<'d, ID>,
    flights: &flight::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
) -> setup::Submission {
    let phase = &raw mut setup.phase;
    if !matches!(setup.phase, Phase::Creating) {
        return setup::Submission::Pending;
    }
    // SAFETY: the selected phase owns this initialized native field.
    let item = unsafe { &mut *setup.payload.creating };
    // SAFETY: the exclusive Setup loan owns this exact initialized Creation.
    let item = unsafe {
        slot::raw::Vacant::new(&mut *ptr::from_mut(item).cast::<MaybeUninit<handles::Creation<'d>>>())
            .assume_init()
    };
    let fd = match handles::CreatedSlot::join(made, item, token) {
        Ok(fd) => fd,
        Err(item) => {
            drop(item.into_uninit());
            return setup::Submission::Pending;
        }
    };
    // SAFETY: Links installed this address before publishing the resident;
    // its backing remains exclusive until terminal native completion.
    let submitted = unsafe {
        dope_core::driver::retained::raw::connect(driver, flights, target, &fd, opts, addr)
    };
    let (tag, result) = match submitted {
        Ok(flight) => {
            // SAFETY: Creation's admitted payload extent covers Connection;
            // join left only its original descriptor prefix initialized.
            drop(unsafe { native::Connection::install(fd, flight) }.into_uninit());
            (Phase::Connecting, setup::Submission::Pending)
        }
        Err(cause) => {
            drop(fd.into_uninit());
            (Phase::Idle, setup::Submission::Failed(cause))
        }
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
    egress: egress::Storage<'d, ID, B, K, IOV, D, O>,
    pending: pending::Queue<'d, ID>,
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
        let pending = pending::Queue::try_new(capacity).map_err(Resource::Allocation)?;
        let egress = egress::Storage::try_new(setup, driver).map_err(Resource::Egress)?;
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
    ) -> Result<Admission<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C>, Resource>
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
            ID,
            input::Tail<'w, 'd, W, M>,
            _,
        >::try_new(capacity)?;
        let receive = driver.receive();
        let limits = domain::Limits::new(capacity, retain, bytes, receive.buffer_len());
        let runtime = end.try_runtime(limits)?;
        let slab =
            slab.try_storage::<input::Ingress<W, M>, C>(receive.buffers(), driver.driver_ref())?;
        Ok((
            Prepared {
                flights: (),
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
    F = flight::Slots<'d, ID>,
    C = (),
> {
    pub(crate) flights: F,
    pub(crate) slab: Resident<'w, 'd, ID, W, S, M, C>,
    pub(crate) egress: egress::Storage<'d, ID, B, K, IOV, D, O>,
    pub(crate) runtime: W::Runtime<'w, 'd, ID>,
    pub(crate) pending: pending::Queue<'d, ID>,
}

impl<'w, 'd: 'w, ID, W, S, M, B, K, const IOV: usize, D, O, C>
    Prepared<'w, 'd, ID, W, S, M, B, K, IOV, D, O, (), C>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
    B: data::raw::Payload<'d>,
    K: Copy,
    D: demand::Mode,
{
    pub(crate) fn commit(
        self,
        flights: flight::Slots<'d, ID>,
    ) -> Prepared<'w, 'd, ID, W, S, M, B, K, IOV, D, O, flight::Slots<'d, ID>, C> {
        let Self {
            flights: (),
            slab,
            egress,
            runtime,
            pending,
        } = self;
        Prepared {
            flights,
            slab,
            egress,
            runtime,
            pending,
        }
    }
}

impl<'w, 'd: 'w, ID, W, S, M, B, K, const IOV: usize, D, O, C>
    Prepared<'w, 'd, ID, W, S, M, B, K, IOV, D, O, flight::Slots<'d, ID>, C>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
    B: data::raw::Payload<'d>,
    K: Copy,
    D: demand::Mode,
{
    // The actual owning Listener/Links installs lifecycle handling before it can submit.
    pub(crate) unsafe fn bind(
        mut self,
        route: lease::Claim<'d, ID>,
    ) -> pool::Connections<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C> {
        self.slab.access().advance_to(route.next_generation());
        let keys = pool::Keyspace::from_claim(&route);
        let Self {
            flights,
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

pub(crate) type Resident<'w, 'd, ID, W, S, M, C = ()> = tail::Table<
    ManuallyDrop<types::Connection<'w, 'd, ID, W, S>>,
    ID,
    input::Tail<'w, 'd, W, M>,
    recv::State<'d, input::Ingress<W, M>, C>,
>;

pub(crate) unsafe fn drop_state<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w, S>(
    connection: *mut types::Connection<'w, 'd, ID, W, S>,
) {
    unsafe { ptr::drop_in_place(ptr::addr_of_mut!((*connection).state)) };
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
            ptr::drop_in_place(&raw mut (*control).engine.operations);
            ptr::drop_in_place(&raw mut (*control).engine.discard);
        } else {
            ptr::drop_in_place(&raw mut (*control).engine);
        }
        ptr::drop_in_place(ptr::addr_of_mut!((*control).terminal));
        ptr::drop_in_place(ptr::addr_of_mut!((*control).wire));
        released
    }
}

pub(crate) type Admission<'w, 'd, ID, W, S, M, B, K, const IOV: usize, D, O, C = ()> = (
    Prepared<'w, 'd, ID, W, S, M, B, K, IOV, D, O, (), C>,
    flight::Need<ID>,
);
