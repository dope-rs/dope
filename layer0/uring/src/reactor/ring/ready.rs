use crate::reactor::register::owned;
use dope_sys::io::reactor::submit::Slot;
use std::{convert::Infallible, os::fd, time};

use dope_sys::{
    engine::{Install, Port, Publish, Receipt},
    io::{Close, reactor::complete},
    ring::enter::{Poll, Progress},
};
use o3::base::num::bounded;

use crate::reactor::{
    buffers, mappings, ring,
    ring::enter::{Enter, Timeout},
    sq,
};

use buffers::GROUP;

#[repr(transparent)]
pub struct Ready<T> {
    pub(crate) owner:
        owned::Buffered<buffers::Producer, GROUP, owned::Registered<T, Option<fd::OwnedFd>>>,
}

impl<T: complete::Token> Ready<T> {
    fn prepare(&mut self) -> (&mut sq::State, ring::ffi::Binding<'_>) {
        let owned::Buffered { owner, storage } = &mut self.owner;
        owner.publish();
        storage.flush();
        (&mut owner.ring.mapped.sq, owner.ring.fd.target())
    }

    pub fn enter(&mut self) -> Enter<'_, T> {
        let (queue, binding) = self.prepare();
        Enter::new(queue, binding)
    }
}

impl<T: complete::Token, H: fd::AsFd> Install<Slot, H> for Ready<T> {
    type Error = crate::Update;

    fn install(&mut self, target: Slot, file: H) -> Result<(), Self::Error> {
        self.owner.registry().install(target, file.as_fd())
    }
}

impl<T: complete::Token> Publish for Ready<T> {
    fn snapshot(&mut self) {
        self.owner.acquire();
    }

    fn publish(&mut self) {
        self.owner.publish();
    }

    fn flush(&mut self) {
        self.owner.storage_mut().flush();
    }
}

impl<T: complete::Token> Port<T> for Ready<T> {
    type Output = Self;
    type Extra = Infallible;
    type Retirement = ();
    type Reject = Infallible;
    type Rest = [Option<Self::Error>; 0];
    type Error = crate::PollError;
    type Queue<'a>
        = sq::Queue<'a, T>
    where
        Self: 'a;

    fn can_accept(&self) -> bool {
        false
    }

    fn acquire(&mut self) -> Result<(), Self::Reject> {
        self.snapshot();
        Ok(())
    }

    fn output(&mut self) -> Option<&mut Self> {
        Some(self)
    }

    fn pop(&mut self) -> Option<Receipt<T, Self::Extra>> {
        Some(Receipt {
            raw: self.owner.pop()?,
            local: None,
        })
    }

    fn refresh(&mut self) -> Result<bounded::raw::U32<0, { u32::MAX }>, Self::Reject> {
        Ok(self.owner.refresh())
    }

    /// Retains the idle queue's exclusive admitted submission vacancy.
    fn try_idle(&mut self) -> Result<Option<sq::Vacancy<'_, T>>, crate::PollError> {
        let (queue, binding) = self.prepare();
        sq::Queue::new(queue)
            .try_idle(binding)
            .map_err(Poll::Submit)
    }

    fn submission(&mut self) -> sq::Queue<'_, T> {
        self.owner.sq()
    }

    fn submit(&mut self) -> Result<(), crate::PollError> {
        let (queue, binding) = self.prepare();
        queue.publish();
        loop {
            Enter::<T>::snapshot(queue, binding)
                .try_submit()
                .map_err(Poll::Submit)?;
            queue.refresh_head();
            if queue.is_empty() {
                return Ok(());
            }
        }
    }

    fn commit(&mut self) -> Result<(), crate::PollError> {
        if matches!(self.advance()?, Progress::Entered) {
            self.owner.ring.mapped.sq.refresh_head();
        }
        Ok(())
    }

    fn advance(&mut self) -> Result<Progress, crate::PollError> {
        self.enter().try_commit().map_err(Poll::Submit)
    }

    fn try_wait(&mut self, timeout: Option<time::Duration>) -> Result<(), crate::PollError> {
        let wait = match timeout {
            Some(value) => Some(Timeout::try_from(value).map_err(Poll::from)?),
            None => None,
        };
        let (queue, binding) = self.prepare();
        queue.publish();
        let submit = queue.pending();
        match binding.try_enter::<true>(submit, false, wait.as_ref()) {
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

    fn cancel_all(&mut self) -> Result<(), (Self::Error, Self::Rest)> {
        self.flush();
        self.owner
            .registry()
            .cancel_all()
            .map_err(|error| (Poll::Cancel(error), []))
    }

    fn retire(&mut self) -> Option<dope_sys::Errno> {
        let failure = self.owner.retire();
        self.owner.ring.mapped.sq.retire();
        failure
    }
}

impl<T> Close for Ready<T> {
    type State = owned::Closing<mappings::Region, ring::Closing<T>>;

    fn try_close(self) -> Result<(), Self::State> {
        let owned::Buffered { owner, storage } = self.owner;
        Self::State::close(owner.try_close(), storage.into_region())
    }
}
