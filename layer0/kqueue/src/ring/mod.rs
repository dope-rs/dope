use o3::{buffer::storage::provided::native, mem::quota};
use std::{convert::Infallible, mem, num::NonZero, os::fd::BorrowedFd, time::Duration};

use crate::{
    reactor::{
        CAPACITY,
        ready::{Poll as _, RECEIPTS, store::Create},
    },
    table::{Files as _, change::Changes as _},
};
use dope_sys::{
    engine::{
        self, Port,
        register::{Interest, Source},
        ring::config::Build,
    },
    io::{
        Close,
        reactor::{
            complete::{self, Queue as _},
            ready::Fault,
            submit::{self, Target},
        },
    },
    memory::buffer,
    ring::enter::Progress,
    table::Install,
};
use o3::base::{marker::ThreadBound, num::bounded};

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

type Done<T> = done::Queue<Event<T>, NonZero<u32>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Slot(NonZero<u32>);

impl Target for Slot {
    const ZERO: Self = Self(NonZero::<u32>::MIN);

    fn from_le([a, b, c]: [u8; 3]) -> Self {
        Self(NonZero::<u32>::MIN.saturating_add(u32::from_le_bytes([a, b, c, 0])))
    }

    fn index(self) -> u32 {
        self.0.get() - 1
    }
}

impl From<Slot> for u32 {
    fn from(slot: Slot) -> Self {
        slot.index()
    }
}

const _: () = assert!(mem::size_of::<Option<Slot>>() == mem::size_of::<u32>());

pub struct Poll<'a, T> {
    entry: (Source<'a>, T),
    _thread: ThreadBound,
}

impl<'a, T: complete::Token> submit::Poll<'a, T> for Poll<'a, T> {
    type Entry = (Source<'a>, T);

    fn new(source: Source<'a>, token: T) -> Self {
        Self {
            entry: (source, token),
            _thread: ThreadBound::NEW,
        }
    }

    fn multi(fd: BorrowedFd<'a>, token: T) -> Self {
        Self::new(Source::new(fd, Interest::Readable), token)
    }

    fn entry(&self) -> &Self::Entry {
        &self.entry
    }
}

pub struct Ring<T: complete::Token, L: buffer::Receive> {
    state: State<T, L>,
    pending: Done<T>,
}

impl<T: complete::Token, L: buffer::Receive> Ring<T, L> {
    pub(crate) fn try_new(config: Build<L>) -> Result<(Self, (native::raw::Address, L)), Create> {
        let capacity = config.complete;
        let (state, context) = State::try_new(config)?;
        let pending = Done::try_new(capacity).map_err(Create::Queue)?;
        Ok((Self { state, pending }, context))
    }
}

impl<T: complete::Token, L: buffer::Receive> Close for Ring<T, L> {
    type State = Infallible;

    fn try_close(self) -> Result<(), Self::State> {
        drop(self);
        Ok(())
    }
}

impl<T: complete::Token, L: buffer::Receive> engine::Install<Slot, Handle> for Ring<T, L> {
    type Error = Install<u32>;

    fn install(&mut self, slot: Slot, handle: Handle) -> Result<(), Self::Error> {
        self.state.files.install(slot, handle)
    }
}

impl<T: complete::Token, L: buffer::Receive> Port<T> for Ring<T, L> {
    type Slot = Slot;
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
        Ok(bounded::raw::U32::clamp(self.pending.len()))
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
        let timeout = if self.pending.is_empty()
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
            || !self.pending.is_empty()
            || self.state.reads.can_resume(self.state.recv.has_free())
        {
            Some(Duration::ZERO)
        } else {
            timeout
        };
        sealed::poll(self, timeout, edits, limit)
    }

    fn try_idle(&mut self) -> Result<Option<Vacancy<'_, T, L>>, Fault> {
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
