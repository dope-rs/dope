use std::{
    mem,
    num::NonZeroI32,
    os::{fd, fd::AsRawFd as _},
    ptr,
};

use dope_sys::engine::{Buffer, register, shutdown::Shutdown};
use o3::mem::slot::{Occupied, raw::Vacant};

use crate::{
    Engine,
    driver::{self, retained::flight, storage::resident::Arena},
    executor,
};

/// Receipt whose owner keeps this exact descriptor open until it is dropped.
pub(super) struct Descriptor(NonZeroI32, register::Interest);

impl Descriptor {
    /// Records a descriptor retained by the enclosing source owner.
    /// # Safety
    /// `source` must remain open until this receipt is dropped.
    pub(super) unsafe fn new(source: register::Source<'_>) -> Self {
        // SAFETY: BorrowedFd excludes -1, so its bitwise complement is nonzero.
        Self(
            unsafe { NonZeroI32::new_unchecked(!source.fd.as_raw_fd()) },
            source.interest,
        )
    }

    pub(super) fn source(&self) -> register::Source<'_> {
        // SAFETY: the nonzero complement excludes -1; source custody keeps the
        // descriptor open throughout this receipt's borrow.
        register::Source {
            fd: unsafe { fd::BorrowedFd::borrow_raw(!self.0.get()) },
            interest: self.1,
        }
    }
}

pub(super) type Parts<Q> = (
    Engine,
    (
        (Arena, flight::Arena),
        (driver::ReceiveArena, super::Source<Q>),
    ),
);

/// Uninitialized storage for one generation or its unfinished native recovery.
pub union Place<Q = ()> {
    ready: mem::ManuallyDrop<mem::MaybeUninit<Parts<Q>>>,
    #[cfg(target_os = "linux")]
    cleanup: mem::ManuallyDrop<mem::MaybeUninit<crate::Resources>>,
    #[cfg(target_os = "linux")]
    release: mem::ManuallyDrop<mem::MaybeUninit<crate::Released>>,
}

impl<Q> Default for Place<Q> {
    fn default() -> Self {
        Self {
            ready: mem::ManuallyDrop::new(mem::MaybeUninit::uninit()),
        }
    }
}

impl<Q> Place<Q> {
    pub(super) fn ready(&mut self, value: Parts<Q>) -> Occupied<'_, Parts<Q>> {
        // SAFETY: every arm is uninitialized storage. The exclusive loan transfers its only destructor.
        Vacant::new(unsafe { &mut *self.ready }).insert(value)
    }
}

type NativeFailure = <crate::Backend as dope_sys::engine::raw::Create<
    driver::life::native::host::Host<crate::Backend>,
    driver::settings::Config,
>>::Error;

impl<Q> Place<Q> {
    #[cfg(target_os = "linux")]
    pub(super) fn refuse(&mut self, error: NativeFailure) -> executor::Error<'_> {
        use dope_sys::engine::ring::create::Failure;
        use driver::{
            result::{IoOperation, Refused},
            storage,
        };

        executor::Error::Refused(match error {
            Failure::Allocation(error) => Refused::Allocation(error),
            Failure::Setup(error) => Refused::kernel(IoOperation::ReactorCreate, error.into()),
            Failure::Layout(error) => Refused::Native(storage::Failure::RingLayout(error)),
            Failure::Mapping(error) => Refused::Native(storage::Failure::Mapping(error.into())),
            Failure::Primary(error) => Refused::Native(error),
            Failure::Cleanup(state) => {
                // SAFETY: this exclusive loan initializes only the named recovery arm.
                return executor::Error::Cleanup(
                    Vacant::new(unsafe { &mut *self.cleanup }).insert(state),
                );
            }
            Failure::Release(Ok(primary)) => Refused::Removal(primary.into()),
            Failure::Release(Err(state)) => {
                // SAFETY: this exclusive loan initializes only the named release arm.
                return executor::Error::Release(
                    Vacant::new(unsafe { &mut *self.release }).insert(state),
                );
            }
        })
    }

    #[cfg(target_os = "macos")]
    pub(super) fn refuse(&mut self, error: NativeFailure) -> executor::Error<'_> {
        use dope_sys::io::reactor::{self, ready::store};
        use driver::result::{Cloexec, IoOperation, Refused};

        executor::Error::Refused(match error {
            store::Create::Buffer(error) => Refused::Buffer(error),
            store::Create::Allocation(error) => Refused::Allocation(error),
            store::Create::Queue(error) => Refused::Queue(error),
            store::Create::Reactor(reactor::Create::Open(error)) => {
                Refused::kernel(IoOperation::ReactorCreate, error.into())
            }
            store::Create::Reactor(reactor::Create::Cloexec(error)) => {
                Refused::ReactorCloexec(Cloexec::Set(error))
            }
        })
    }
}

pub(in crate::driver) type Closing<B = Engine> = <B as Shutdown>::State;

pub(super) fn close(
    backend: Occupied<'_, Engine>,
    shared: Occupied<'_, driver::ReceiveArena>,
) -> Result<(), Closing> {
    const { assert!(!mem::needs_drop::<<Engine as Buffer>::Context>()) };
    // SAFETY: native retirement ended every loan from this consumed arena.
    // Its concrete buffer has no destructor, and Shared's other fields
    // neither access it nor issue native work. No projection survives
    // the arena's destruction; only this owner reaches native shutdown.
    let buffer = unsafe { ptr::read(shared.context().buffer()) };
    drop(shared);
    backend.into_inner().try_shutdown(buffer)
}
