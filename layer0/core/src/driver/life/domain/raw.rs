use std::{
    mem,
    num::NonZeroI32,
    os::{fd, fd::AsRawFd as _},
    ptr,
};

use dope_sys::{
    engine::{
        Buffer, register,
        shutdown::{self, Cleanup as _, Shutdown},
    },
    io::{Close, Retry as _},
};

use crate::{
    Engine,
    driver::{self, life::domain, result::Kernel, retained::flight, storage::resident::Arena},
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

pub(in crate::driver) struct Runtime {
    pub(in crate::driver) backend: Engine,
    pub(in crate::driver) resident: Arena,
    pub(in crate::driver) flights: flight::Arena,
    pub(in crate::driver) shared: driver::ReceiveArena,
}

pub(in crate::driver) struct Closing<B: Shutdown = Engine>(Option<B::State>);

impl Runtime {
    pub(in crate::driver) fn new(
        backend: Engine,
        resident: Arena,
        shared: driver::ReceiveArena,
    ) -> Self {
        Self {
            backend,
            flights: flight::Arena::new(),
            resident,
            shared,
        }
    }

    pub(in crate::driver) fn close(self) -> Closing {
        let Self {
            backend, shared, ..
        } = self;
        const { assert!(!mem::needs_drop::<<Engine as Buffer>::Context>()) };
        // SAFETY: native retirement ended every loan from this consumed arena.
        // Its concrete buffer has no destructor, and Shared's other fields
        // neither access it nor issue native work. No projection survives
        // the arena's destruction; only this owner reaches native shutdown.
        let buffer = unsafe { ptr::read(shared.context().buffer()) };
        drop(shared);
        Closing(backend.try_shutdown(buffer).err())
    }
}

impl<B: Shutdown> Closing<B>
where
    Kernel: From<<B::State as shutdown::Cleanup>::Error>,
{
    pub(super) fn failure(&self) -> Option<domain::Unmap> {
        self.0
            .as_ref()
            .map(|state| domain::Unmap::native(state.failure()))
    }

    /// Retries the retained owner, returning the exact failure of the attempt it rejects.
    pub(super) fn try_close(
        &mut self,
        mut report: impl FnMut(domain::Unmap),
    ) -> Result<(), (&mut Self, domain::Unmap)> {
        let Some(state) = self.0.take() else {
            return Ok(());
        };
        let (owner, error) = state.recover().into_parts();
        let error: shutdown::Failure<<B::State as shutdown::Cleanup>::Error> = error.into();
        report(domain::Unmap::native(error));
        match owner.try_close() {
            Ok(()) => Ok(()),
            Err(state) => {
                let failure = domain::Unmap::native(state.failure());
                self.0 = Some(state);
                Err((self, failure))
            }
        }
    }
}
