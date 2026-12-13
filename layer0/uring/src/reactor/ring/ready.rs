use crate::reactor::register::owned;
use std::{convert::Infallible, os::fd, time};

use dope_sys::{
    engine::{Install, Port, Publish, Queue as _, Receipt},
    io::{Close, reactor::complete},
    memory::buffer::{Receive, provided::Producer as _},
    ring::enter::{Poll, Progress},
    thread,
};
use o3::base::num::bounded;

use crate::reactor::{
    buffers, mappings, ring,
    ring::enter::{self, Enter, Timeout},
    sq,
};

use buffers::GROUP;

#[repr(transparent)]
pub struct Ready<T, L: Receive> {
    pub(crate) owner: owned::Buffered<buffers::Producer<L>, GROUP, owned::Registered<T>>,
}

impl<T: complete::Token, L: Receive> Ready<T, L> {
    pub fn layout(&self) -> L {
        self.owner.storage.layout()
    }

    fn prepare(&mut self) -> (&mut sq::State, ring::ffi::Binding<'_>) {
        let owned::Buffered { owner, storage } = &mut self.owner;
        owner.publish();
        storage.flush();
        (
            &mut owner.ring.mapped.sq,
            ring::ffi::Binding::registered(&owner.auth),
        )
    }

    pub fn enter(&mut self) -> Enter<'_, T> {
        let (queue, binding) = self.prepare();
        Enter::new(queue, binding)
    }

    pub(crate) fn try_end(self, _: thread::raw::Ended) -> Result<(), <Self as Close>::State> {
        let owned::Buffered { owner, storage } = self.owner;
        let closed = owner.ring.try_close().map_err(owned::Retained::mapping);
        owned::Closing::close(closed, storage.into_region())
    }
}

impl<T: complete::Token, L: Receive, H: fd::AsFd> Install<sq::Fixed, H> for Ready<T, L> {
    type Error = crate::Update;

    fn install(&mut self, target: sq::Fixed, file: H) -> Result<(), Self::Error> {
        self.owner.registry().install(target, file.as_fd())
    }
}

impl<T: complete::Token, L: Receive> Publish for Ready<T, L> {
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

impl<T: complete::Token, L: Receive> Port<T> for Ready<T, L> {
    type Output = Self;
    type Extra = Infallible;
    type Retirement = ();
    type Reject = Infallible;
    type Rest = [Option<Self::Error>; 0];
    type Slot = sq::Fixed;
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
        loop {
            self.enter().try_submit().map_err(Poll::Submit)?;
            let mut queue = self.submission();
            queue.refresh();
            if queue.is_empty() {
                return Ok(());
            }
        }
    }

    fn commit(&mut self) -> Result<(), crate::PollError> {
        if matches!(self.advance()?, Progress::Entered) {
            self.submission().refresh();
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
        let submit = enter::publish(queue);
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
}

impl<T, L: Receive> Close for Ready<T, L> {
    type State = owned::Closing<mappings::Region, owned::Retained<T>>;

    fn try_close(self) -> Result<(), Self::State> {
        let owned::Buffered { owner, storage } = self.owner;
        Self::State::close(owner.try_close(), storage.into_region())
    }
}
