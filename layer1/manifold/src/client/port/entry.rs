use std::{cell, mem, ops::ControlFlow, task};

use dope_core::driver::route::KeyTag;
use dope_core::driver::schedule::ready;

use crate::{
    client::{close, conn, port::error},
    network::conn::{egress, identity},
};

pub(super) struct Entry<'d, I: identity::Identity> {
    state: cell::Cell<State<'d, I>>,
    write: cell::Cell<WriteState>,
    generation: cell::Cell<Generation>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
struct Generation(u64);

#[derive(Clone, Copy)]
pub(super) enum Signal {
    Clear,
    Shutdown,
}

#[derive(Clone, Copy)]
enum WriteState {
    Open,
    Sealed,
    Close(close::Directive),
    Shutdown,
}

impl WriteState {
    const fn is_open(self) -> bool {
        matches!(self, Self::Open)
    }

    const fn shutdown(self) -> Self {
        match self {
            Self::Open | Self::Sealed | Self::Shutdown => Self::Shutdown,
            Self::Close(_) => self,
        }
    }
}

#[derive(Clone, Copy)]
struct Publication<'d, I: identity::Identity> {
    connection: I,
    ready: ready::Target<'d>,
}

#[derive(Clone, Copy)]
enum State<'d, I: identity::Identity> {
    Idle,
    Active(Publication<'d, I>),
    Suspended(Publication<'d, I>),
    Publishing(Publication<'d, I>),
    Draining(Publication<'d, I>),
    Retired(Publication<'d, I>),
}

impl<'d, I: identity::Identity> State<'d, I> {
    fn publication(self) -> Option<Publication<'d, I>> {
        match self {
            Self::Idle => None,
            Self::Active(live)
            | Self::Suspended(live)
            | Self::Publishing(live)
            | Self::Draining(live)
            | Self::Retired(live) => Some(live),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Transaction<'a, 'd, I: identity::Identity> {
    entry: &'a Entry<'d, I>,
    generation: Generation,
}

impl<'d, I: identity::Identity> Transaction<'_, 'd, I> {
    fn active(self) -> Option<Publication<'d, I>> {
        match self.entry.state.get() {
            State::Active(live) if self.entry.generation.get() == self.generation => Some(live),
            _ => None,
        }
    }

    pub(super) fn paused(self) -> ControlFlow<()> {
        match self.entry.state.get() {
            State::Suspended(_) => ControlFlow::Continue(()),
            _ => ControlFlow::Break(()),
        }
    }

    pub(super) fn can_write(self) -> bool {
        self.active().is_some() && self.entry.write.get().is_open()
    }

    pub(super) fn begin(self) -> task::Poll<()> {
        let Some(live) = self.active() else {
            return task::Poll::Pending;
        };
        if !self.entry.write.get().is_open() {
            return task::Poll::Pending;
        }
        self.entry.state.set(State::Publishing(live));
        task::Poll::Ready(())
    }

    pub(super) fn restore(self, empty: bool) -> Signal {
        match self.entry.state.get() {
            State::Suspended(live) => self.entry.state.set(State::Active(live)),
            State::Active(_) if self.entry.generation.get() == self.generation => {}
            _ => return Signal::Clear,
        }
        if empty && self.entry.is_shutdown() {
            self.entry.write.set(WriteState::Sealed);
            return Signal::Shutdown;
        }
        Signal::Clear
    }

    pub(super) fn mark_ready(self) {
        if let Some(live) = self.active() {
            live.ready.wake();
        }
    }
}

impl<I: identity::Identity> Default for Entry<'_, I> {
    fn default() -> Self {
        Self {
            state: cell::Cell::new(State::Idle),
            write: cell::Cell::new(WriteState::Open),
            generation: cell::Cell::new(Generation::INITIAL),
        }
    }
}

impl<'d, I: identity::Identity> Entry<'d, I> {
    fn active(&self, conn: I) -> Option<Publication<'d, I>> {
        match self.state.get() {
            State::Active(live) if live.connection == conn => Some(live),
            _ => None,
        }
    }

    fn proof(&self) -> Transaction<'_, 'd, I> {
        Transaction {
            entry: self,
            generation: self.generation.get(),
        }
    }

    pub(super) fn transaction(&self, conn: I) -> Option<Transaction<'_, 'd, I>> {
        self.active(conn)?;
        Some(self.proof())
    }

    pub(super) fn writable(&self, conn: I) -> Option<Transaction<'_, 'd, I>> {
        let proof = self.transaction(conn)?;
        self.write.get().is_open().then_some(proof)
    }

    pub(super) fn suspend(&self, conn: I) -> Option<Transaction<'_, 'd, I>> {
        let live = self.active(conn)?;
        if matches!(self.write.get(), WriteState::Close(_)) {
            return None;
        }
        self.state.set(State::Suspended(live));
        Some(self.proof())
    }

    pub(super) fn finish(&self) {
        let State::Publishing(live) = self.state.get() else {
            unreachable!("publish")
        };
        self.state.set(State::Active(live));
        live.ready.wake();
    }

    pub(super) fn retired(&self) {
        let State::Draining(live) = self.state.get() else {
            unreachable!("draining")
        };
        self.state.set(State::Retired(live));
    }

    fn invalidate(&self) {
        if let Some(next) = self.generation.get().next() {
            self.generation.set(next);
        }
    }

    pub(super) fn retire(&self, conn: I) -> ControlFlow<egress::Cleared> {
        let state = self.state.get();
        let (State::Active(live)
        | State::Suspended(live)
        | State::Publishing(live)
        | State::Draining(live)) = state
        else {
            return ControlFlow::Break(egress::Cleared::Done);
        };
        if live.connection != conn {
            return ControlFlow::Break(egress::Cleared::Done);
        }
        if matches!(state, State::Publishing(_)) {
            if self.write.get().is_open() {
                self.write.set(WriteState::Sealed);
            }
            return ControlFlow::Break(egress::Cleared::Retry);
        }
        if !matches!(state, State::Draining(_)) {
            if !matches!(self.write.get(), WriteState::Close(_)) {
                self.write.set(WriteState::Sealed);
            }
            self.invalidate();
            self.state.set(State::Draining(live));
        }
        ControlFlow::Continue(())
    }

    pub(super) fn try_activate(
        &self,
        conn: I,
        ready: ready::Target<'d>,
    ) -> Result<(), error::Open> {
        match self.state.get() {
            State::Idle => {}
            State::Retired(live) if live.connection != conn => {}
            _ => return Err(error::Open::Occupied),
        }
        let next = self.generation.get().next().ok_or(error::Open::Exhausted)?;
        self.generation.set(next);
        self.write.set(WriteState::Open);
        self.state.set(State::Active(Publication {
            connection: conn,
            ready,
        }));
        Ok(())
    }

    /// Seals writers and restores Active, invalidating the suspended loan.
    /// Its exclusive Requests borrow prevents another suspension until that
    /// loan ends, even when the generation cannot advance.
    pub(super) fn close(&self, conn: I, rule: close::Directive) {
        let state = self.state.get();
        let Some(live) = state.publication() else {
            return;
        };
        if live.connection != conn {
            return;
        }
        let ready = if matches!(state, State::Publishing(_)) {
            None
        } else {
            if matches!(state, State::Suspended(_)) {
                self.invalidate();
                self.state.set(State::Active(live));
            }
            Some(live.ready)
        };
        let rule = match self.write.get() {
            WriteState::Close(current) => current.merge(rule),
            WriteState::Open | WriteState::Sealed | WriteState::Shutdown => rule,
        };
        self.write.set(WriteState::Close(rule));
        if let Some(ready) = ready {
            ready.wake();
        }
    }

    pub(super) fn take_close(&self, conn: I) -> Option<close::Directive> {
        if self.state.get().publication()?.connection != conn {
            return None;
        }
        let WriteState::Close(rule) = self.write.get() else {
            return None;
        };
        self.write.set(WriteState::Sealed);
        Some(rule)
    }

    pub(super) fn shutdown(&self, conn: I) -> Result<(), error::Shutdown> {
        let state = self.state.get();
        let ready = match state {
            State::Publishing(live) if live.connection == conn => None,
            State::Active(live) if live.connection == conn => Some(live.ready),
            _ => return Err(error::Shutdown::Inactive),
        };
        self.write.set(self.write.get().shutdown());
        if let Some(ready) = ready {
            ready.wake();
        }
        Ok(())
    }

    pub(super) fn is_shutdown(&self) -> bool {
        matches!(self.write.get(), WriteState::Shutdown)
    }
}

impl Generation {
    const INITIAL: Self = Self(0);

    fn next(self) -> Option<Self> {
        self.0.checked_add(1).map(Self)
    }
}

const _: () = assert!(mem::size_of::<Signal>() == mem::size_of::<bool>());
const _: () = assert!(
    mem::size_of::<Transaction<'static, 'static, conn::Id<'static, KeyTag<0>>>>()
        == mem::size_of::<usize>() + mem::size_of::<Generation>()
);

const _: () = assert!(
    mem::size_of::<State<'static, conn::Id<'static, KeyTag<0>>>>()
        <= mem::size_of::<Publication<'static, conn::Id<'static, KeyTag<0>>>>()
            + mem::size_of::<usize>()
);
