use crate::reactor::register::owned;
use std::{os::fd, time};

use dope_sys::{
    io::{Close, reactor::complete},
    memory,
    memory::buffer::provided::Producer as _,
    ring::{
        cqe,
        enter::{Poll, Progress},
    },
};
use o3::base::num::bounded;

use crate::reactor::{
    buffers, mappings, ring,
    ring::enter::{self, Enter, Timeout},
    sq,
};

use buffers::GROUP;

#[repr(transparent)]
pub struct Ready<T, L: memory::raw::Receive> {
    pub(crate) owner: owned::Buffered<buffers::raw::Producer<L>, GROUP, owned::Registered<T>>,
}

impl<T: complete::raw::Token, L: memory::raw::Receive> Ready<T, L> {
    pub fn acquire(&mut self) {
        self.owner.acquire();
    }

    pub fn publish(&mut self) {
        self.owner.publish();
    }

    pub fn pop(&mut self) -> Option<cqe::Cqe<T>> {
        self.owner.pop()
    }

    pub fn refresh(&mut self) -> bounded::raw::U32<0, { u32::MAX }> {
        self.owner.refresh()
    }

    pub fn layout(&self) -> L {
        self.owner.storage.layout()
    }

    pub fn flush(&mut self) {
        self.owner.storage_mut().flush();
    }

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
    pub fn try_idle(&mut self) -> Result<Option<sq::raw::Vacancy<'_, T>>, crate::PollError> {
        let (queue, binding) = self.prepare();
        sq::raw::Queue::new(queue)
            .try_idle(binding)
            .map_err(Poll::Submit)
    }

    pub fn enter(&mut self) -> Enter<'_, T> {
        let (queue, binding) = self.prepare();
        Enter::new(queue, binding)
    }

    pub fn submission(&mut self) -> sq::raw::Queue<'_, T> {
        self.owner.sq()
    }

    pub fn submit(&mut self) -> Result<(), crate::PollError> {
        loop {
            self.enter().try_submit().map_err(Poll::Submit)?;
            let mut queue = self.submission();
            queue.refresh();
            if queue.is_empty() {
                return Ok(());
            }
        }
    }

    pub fn commit(&mut self) -> Result<(), crate::PollError> {
        if matches!(self.advance()?, Progress::Entered) {
            self.submission().refresh();
        }
        Ok(())
    }

    pub fn advance(&mut self) -> Result<Progress, crate::PollError> {
        self.enter().try_commit().map_err(Poll::Submit)
    }

    pub fn try_wait(&mut self, timeout: Option<time::Duration>) -> Result<(), crate::PollError> {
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

    pub fn install(
        &mut self,
        target: sq::Fixed,
        file: fd::BorrowedFd<'_>,
    ) -> Result<(), crate::Update> {
        self.owner.registry().install(target, file)
    }

    pub fn cancel_all(&mut self) -> Result<(), crate::PollError> {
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
