use o3::{buffer::storage::provided::native, mem::quota};
use std::{convert::Infallible, time::Duration};

use crate::reactor::{
    CAPACITY,
    ready::{RECEIPTS, store::Create},
};
use dope_sys::{
    engine::{self, Port, ring::config::Build},
    io::{
        Close,
        reactor::{complete, ready::Fault, submit::Slot},
    },
    memory::Receive,
    ring::enter::Progress,
    table::Install,
};
use o3::base::num::bounded;

use crate::{
    reactor::State,
    ring::{event::Event, queue::Vacancy},
    sockets::Handle,
    store::done,
};

pub mod control;
pub(crate) mod event;
pub mod queue;
pub(crate) mod sealed;

type Done<T> = done::Queue<Event<T>>;

pub struct Ring<T: complete::Token> {
    state: State<T>,
    pending: Done<T>,
}

impl<T: complete::Token> Ring<T> {
    pub(crate) fn try_new(
        config: Build,
    ) -> Result<(Self, (native::raw::Address, Receive)), Create> {
        let capacity = config.complete;
        let (state, context) = State::try_new(config)?;
        let pending = Done::try_new(capacity).map_err(Create::Queue)?;
        Ok((Self { state, pending }, context))
    }
}

impl<T: complete::Token> Close for Ring<T> {
    type State = Infallible;

    fn try_close(self) -> Result<(), Self::State> {
        drop(self);
        Ok(())
    }
}

impl<T: complete::Token> engine::Install<Slot, Handle> for Ring<T> {
    type Error = Install<u32>;

    fn install(&mut self, slot: Slot, handle: Handle) -> Result<(), Self::Error> {
        self.state.files.install(slot, handle)
    }
}

impl<T: complete::Token> Port<T> for Ring<T> {
    type Extra = engine::Local;
    type Retirement = engine::Retirement;
    type Reject = Fault;
    type Rest = [Option<Fault>; RECEIPTS - 1];
    type Error = Fault;
    type Output = Infallible;
    type Queue<'a>
        = &'a mut Self
    where
        Self: 'a;

    fn is_terminal(extra: &Self::Extra) -> bool {
        matches!(extra, engine::Local::Terminal)
    }

    fn acquire(&mut self) -> Result<(), Fault> {
        if self.state.stopping {
            return Ok(());
        }
        self.state.poll.check()?;
        sealed::acquire(self)
    }

    fn pop(&mut self) -> Option<engine::Receipt<T, Self::Extra>> {
        let event = match self.pending.pop_front() {
            Some(event) => event,
            None => return self.state.terminal().map(Event::terminal),
        };
        Some(Event::receipt(event))
    }

    fn refresh(&mut self) -> Result<bounded::raw::U32<0, { u32::MAX }>, Fault> {
        self.acquire()?;
        Ok(bounded::raw::U32::clamp(self.pending.entries().len()))
    }

    fn output(&mut self) -> Option<&mut Infallible> {
        None
    }

    fn submission(&mut self) -> &mut Self {
        self
    }

    fn commit(&mut self) -> Result<(), Fault> {
        self.advance()?;
        Ok(())
    }

    fn advance(&mut self) -> Result<Progress, Fault> {
        self.state.poll.check()?;
        if self.state.has_changes() {
            sealed::flush(self)?;
            Ok(Progress::Entered)
        } else {
            Ok(Progress::Idle)
        }
    }

    fn try_wait(&mut self, timeout: Option<Duration>) -> Result<(), Fault> {
        let timeout = if self.pending.entries().is_empty()
            && !self.state.reads.can_resume(self.state.recv.has_free())
        {
            timeout
        } else {
            Some(Duration::ZERO)
        };
        sealed::wait(self, timeout)
    }

    fn enter_turn<Tag>(
        &mut self,
        timeout: Option<Duration>,
        commit: bool,
        budget: &quota::Ledger<Tag>,
    ) -> Result<(), Fault> {
        let changes = self.state.files.changes().len();
        let edits = budget.lease_up::<()>(changes);
        let limit = if commit { 0 } else { CAPACITY };
        let timeout = if commit
            || edits.remaining() < changes
            || !self.pending.entries().is_empty()
            || self.state.reads.can_resume(self.state.recv.has_free())
        {
            Some(Duration::ZERO)
        } else {
            timeout
        };
        sealed::poll(self, timeout, edits, limit)
    }

    fn try_idle(&mut self) -> Result<Option<Vacancy<'_, T>>, Fault> {
        match self.advance()? {
            Progress::Entered => Ok(None),
            Progress::Idle => Ok(Vacancy::try_new(self)),
        }
    }

    fn cancel_all(&mut self) -> Result<(), (Fault, Self::Rest)> {
        let state = &mut self.state;
        state
            .stage_delete()
            .map_err(|first| (state.poll.fail(first), [None; RECEIPTS - 1]))?;
        state
            .poll
            .revoke(&mut state.files)
            .map_err(|errors| (errors.first, errors.rest))?;
        state.stopping = true;
        Ok(())
    }

    fn can_accept(&self) -> bool {
        self.state.files.can_accept()
    }

    fn retire(&mut self) -> Option<dope_sys::Errno> {
        self.state.poll.fail(Fault::Retired);
        self.state.source = None;
        self.state.stopping = true;
        None
    }
}
