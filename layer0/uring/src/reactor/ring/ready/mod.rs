use crate::reactor::register::owned;
use std::{os::fd, time};

use dope_sys::{
    io::{
        Close,
        reactor::{complete, submit::Queue as _},
    },
    kernel, memory,
    memory::buffer::{provided, provided::Producer as _},
    ring::{
        Access as _, Source,
        enter::{Enter as _, Poll, Progress},
        ready,
        ready::Error,
        register::{Registered as _, Registry as _},
    },
    table::token,
};
use o3::base::num::bounded;

use crate::{
    Backend, Ring, error,
    reactor::{
        buffers, cq, mappings, register, ring,
        ring::enter::{self, Timeout},
        sq,
    },
};

const GROUP: u16 = <Backend as provided::Source>::PROVIDED;

#[repr(transparent)]
pub struct Ready<T, L: memory::raw::Receive> {
    pub(crate) owner: owned::Buffered<buffers::raw::Producer<L>, GROUP, owned::Registered<T>>,
}

type Failure<T, L> = Error<
    Ring<T>,
    buffers::raw::Producer<L>,
    <buffers::raw::Producer<L> as provided::Producer>::Error,
    register::Attempt<T>,
    owned::Registered<T>,
    kernel::Errno<error::Register<22>>,
>;

impl<T: complete::raw::Token, L: memory::raw::Receive> ready::Complete for Ready<T, L> {
    type Token = T;
    type Layout = L;
    type Entry = cq::Entry<T>;

    fn acquire(&mut self) {
        self.owner.acquire();
    }

    fn publish(&mut self) {
        self.owner.publish();
    }

    fn pop(&mut self) -> Option<Self::Entry> {
        self.owner.pop()
    }

    fn refresh(&mut self) -> bounded::raw::U32<0, { u32::MAX }> {
        self.owner.refresh()
    }

    fn layout(&self) -> L {
        self.owner.storage.layout()
    }

    fn flush(&mut self) {
        self.owner.storage_mut().flush();
    }
}

impl<T: complete::raw::Token, L: memory::raw::Receive> Ready<T, L> {
    fn prepare(&mut self) -> (&mut sq::raw::State, ring::ffi::Binding<'_>) {
        let owned::Buffered { owner, storage } = &mut self.owner;
        owner.publish();
        storage.flush();
        (
            &mut owner.ring.mapped.sq,
            ring::ffi::Binding::registered(&owner.auth),
        )
    }

    /// Retains the idle queue's exclusive admitted submission vacancy.
    pub fn try_idle(
        &mut self,
    ) -> Result<Option<sq::raw::Vacancy<'_, T>>, <Backend as Source>::Poll> {
        let (queue, binding) = self.prepare();
        sq::raw::Queue::new(queue)
            .try_idle(binding)
            .map_err(Poll::Submit)
    }
}

impl<T: complete::raw::Token, L: memory::raw::Receive> ready::Ready for Ready<T, L> {
    type Ring = Ring<T>;
    type Context = buffers::raw::Context<L>;
    type Producer = buffers::raw::Producer<L>;
    type Registration = register::Attempt<T>;
    type Registered = owned::Registered<T>;
    type Error = kernel::Errno<error::Enter>;
    type BufferError = kernel::Errno<error::Register<22>>;
    type InstallError = kernel::Errno<error::Register<6>>;
    type CancelError = kernel::Errno<error::Register<24>>;
    type Target = sq::Fixed;
    type Queue<'q>
        = sq::raw::Queue<'q, T>
    where
        Self: 'q;
    type Enter<'q>
        = ring::Enter<'q, T>
    where
        Self: 'q;

    fn enter(&mut self) -> ring::Enter<'_, T> {
        let (queue, binding) = self.prepare();
        ring::Enter::new(queue, binding)
    }

    fn submission(&mut self) -> sq::raw::Queue<'_, T> {
        self.owner.sq()
    }

    fn submit(&mut self) -> Result<(), Poll<Self::Error, Self::CancelError>> {
        loop {
            self.enter().try_submit().map_err(Poll::Submit)?;
            let mut queue = self.submission();
            queue.refresh();
            if queue.is_empty() {
                return Ok(());
            }
        }
    }

    fn commit(&mut self) -> Result<(), Poll<Self::Error, Self::CancelError>> {
        if matches!(self.advance()?, Progress::Entered) {
            self.submission().refresh();
        }
        Ok(())
    }

    fn advance(&mut self) -> Result<Progress, Poll<Self::Error, Self::CancelError>> {
        self.enter().try_commit().map_err(Poll::Submit)
    }

    fn try_wait(
        &mut self,
        timeout: Option<time::Duration>,
    ) -> Result<(), Poll<Self::Error, Self::CancelError>> {
        let wait = match timeout {
            Some(value) => Some(Timeout::try_from(value).map_err(Poll::from)?),
            None => None,
        };
        let (queue, binding) = self.prepare();
        let submit = enter::publish(queue);
        match enter::wait(binding, submit, wait) {
            Ok(()) => Ok(()),
            Err(errno)
                if errno.code().get() == libc::ETIME
                    || errno.is_code(dope_sys::Errno::INTERRUPTED) =>
            {
                Ok(())
            }
            Err(code) => Err(Poll::Wait(code)),
        }
    }

    fn install(
        &mut self,
        target: sq::Fixed,
        file: fd::BorrowedFd<'_>,
    ) -> Result<(), Self::InstallError> {
        self.owner.registry().install(target, file)
    }

    fn cancel_all(&mut self) -> Result<(), Poll<Self::Error, Self::CancelError>> {
        self.owner.storage_mut().flush();
        self.owner.registry().cancel_all().map_err(Poll::Cancel)
    }
}

impl<T, L: memory::raw::Receive> Close for Ready<T, L> {
    type State = owned::Closing<mappings::Region, owned::Retained<T>>;

    fn try_close(self) -> Result<(), Self::State> {
        let owned::Buffered { owner, storage } = self.owner;
        Self::State::close(owner.try_close(), storage.into_region())
    }
}

mod bind;
mod create;
mod wait;
