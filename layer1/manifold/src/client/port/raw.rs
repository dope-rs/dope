use std::{cell, mem, mem::MaybeUninit, ops::ControlFlow, task};

use dope_core::driver::route::{Identity, KeyTag};
use dope_core::driver::schedule::ready;

use crate::client::port::Drain;
use crate::network::conn::egress::credit;
use crate::{
    client::{close, conn, port::error},
    network::conn::{egress, identity},
};

pub(super) fn discard<B, ID: Identity, K: Copy>(
    drain: Drain<'_, '_, '_, '_, B, ID, K>,
) -> egress::Cleared {
    let queue = drain.slot.queue();
    let account = credit::Lane::new(queue).account();
    let mut head = account.state().links.head();
    while let Some(index) = head {
        let Some(_permit) = drain.work.permit() else {
            return egress::Cleared::Retry;
        };
        let node = queue.pool.store.node(index);
        // SAFETY: the exclusive token keeps this head current. The remaining tuple field
        // drops the payload in its slot before the next permit.
        head = unsafe { node.retire(queue, account, index, drain.token) }.0;
    }
    drain.done()
}

pub(super) struct Entry<'d, I: identity::Identity> {
    pub(super) state: cell::Cell<State>,
    publication: cell::Cell<MaybeUninit<Publication<'d, I>>>,
    pub(super) write: cell::Cell<WriteState>,
    generation: cell::Cell<Generation>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
struct Generation(u64);

#[derive(Clone, Copy)]
#[repr(u8)]
pub(super) enum Signal {
    Shutdown,
    Clear,
}

#[derive(Clone, Copy)]
pub(super) enum WriteState {
    Open,
    Sealed,
    Close(close::Directive),
    Shutdown,
}

impl WriteState {
    pub(super) const fn is_open(self) -> bool {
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
pub(super) struct Publication<'d, I: identity::Identity> {
    connection: I,
    pub(super) ready: ready::Target<'d>,
}

#[derive(Clone, Copy)]
pub(super) enum State {
    Idle,
    Active,
    Suspended,
    Publishing,
    Draining,
    Retired,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) struct Transaction<I: identity::Identity> {
    connection: I,
    generation: Generation,
}

impl<I: identity::Identity> Default for Entry<'_, I> {
    fn default() -> Self {
        Self {
            state: cell::Cell::new(State::Idle),
            publication: cell::Cell::new(MaybeUninit::uninit()),
            write: cell::Cell::new(WriteState::Open),
            generation: cell::Cell::new(Generation::INITIAL),
        }
    }
}

impl<'d, I: identity::Identity> Entry<'d, I> {
    /// # Safety
    /// The entry is not Idle. The borrow ends before another activation.
    pub(super) unsafe fn publication(&self) -> &Publication<'d, I> {
        unsafe { (&*self.publication.as_ptr()).assume_init_ref() }
    }

    pub(super) fn transaction(&self, conn: I) -> Option<Transaction<I>> {
        if !matches!(self.state.get(), State::Active) {
            return None;
        }
        // SAFETY: activation installed this publication before Active.
        let live = unsafe { self.publication() }.connection;
        if live != conn {
            return None;
        }
        Some(Transaction {
            connection: conn,
            generation: self.generation.get(),
        })
    }

    pub(super) fn writable(&self, conn: I) -> Option<Transaction<I>> {
        let proof = self.transaction(conn)?;
        self.write.get().is_open().then_some(proof)
    }

    pub(super) fn begin(&self, proof: Transaction<I>) -> task::Poll<()> {
        if self.generation.get() != proof.generation || !self.write.get().is_open() {
            return task::Poll::Pending;
        }
        if !matches!(self.state.get(), State::Active) {
            return task::Poll::Pending;
        }
        // SAFETY: Active retains the initialized publication; this borrow ends here.
        let live = unsafe { self.publication() }.connection;
        if live != proof.connection {
            return task::Poll::Pending;
        }
        self.state.set(State::Publishing);
        task::Poll::Ready(())
    }

    pub(super) fn can_write(&self, proof: Transaction<I>) -> bool {
        self.transaction(proof.connection) == Some(proof) && self.write.get().is_open()
    }

    pub(super) fn is_suspended(&self, proof: Transaction<I>) -> bool {
        if self.generation.get() != proof.generation
            || !matches!(self.state.get(), State::Suspended)
        {
            return false;
        }
        // SAFETY: Suspended retains the same activation's publication.
        let live = unsafe { self.publication() }.connection;
        live == proof.connection
    }

    pub(super) fn suspend(&self, conn: I) -> Option<Transaction<I>> {
        let proof = self.transaction(conn)?;
        if matches!(self.write.get(), WriteState::Close(_)) {
            return None;
        }
        self.state.set(State::Suspended);
        Some(proof)
    }

    pub(super) fn restore(&self, proof: Transaction<I>) {
        if self.is_suspended(proof) {
            self.state.set(State::Active);
        }
    }

    pub(super) fn retire(&self, conn: I) -> ControlFlow<egress::Cleared> {
        let state = self.state.get();
        if matches!(state, State::Idle | State::Retired) {
            return ControlFlow::Break(egress::Cleared::Done);
        }
        // SAFETY: every remaining phase retains the initialized publication.
        if unsafe { self.publication() }.connection != conn {
            return ControlFlow::Break(egress::Cleared::Done);
        }
        if matches!(state, State::Publishing) {
            if self.write.get().is_open() {
                self.write.set(WriteState::Sealed);
            }
            return ControlFlow::Break(egress::Cleared::Retry);
        }
        if !matches!(state, State::Draining) {
            if !matches!(self.write.get(), WriteState::Close(_)) {
                self.write.set(WriteState::Sealed);
            }
            let _ = Generation::advance(&self.generation);
            self.state.set(State::Draining);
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
            // SAFETY: Retired retains the previous activation's publication.
            State::Retired
                if {
                    let live = unsafe { self.publication() }.connection;
                    live != conn
                } => {}
            State::Active
            | State::Suspended
            | State::Publishing
            | State::Draining
            | State::Retired => {
                return Err(error::Open::Occupied);
            }
        }
        Generation::advance(&self.generation)?;
        self.write.set(WriteState::Open);
        self.publication.set(MaybeUninit::new(Publication {
            connection: conn,
            ready,
        }));
        self.state.set(State::Active);
        Ok(())
    }

    /// Seals writers and restores Active, invalidating the suspended loan.
    /// Its exclusive Requests borrow prevents another suspension until that
    /// loan ends, even when the generation cannot advance.
    pub(super) fn close(&self, conn: I, rule: close::Directive) {
        let state = self.state.get();
        if matches!(state, State::Idle) {
            return;
        }
        // SAFETY: every state other than Idle retains the last publication.
        let live = *unsafe { self.publication() };
        if live.connection != conn {
            return;
        }
        let ready = if matches!(state, State::Publishing) {
            None
        } else {
            if matches!(state, State::Suspended) {
                let _ = Generation::advance(&self.generation);
                self.state.set(State::Active);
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
        if matches!(self.state.get(), State::Idle) {
            return None;
        }
        // SAFETY: every state other than Idle retains the last publication.
        let live = unsafe { self.publication() }.connection;
        if live != conn {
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
        if !matches!(state, State::Publishing | State::Active) {
            return Err(error::Shutdown::Inactive);
        }
        // SAFETY: Active and Publishing retain this initialized publication.
        let live = *unsafe { self.publication() };
        if live.connection != conn {
            return Err(error::Shutdown::Inactive);
        }
        let ready = if matches!(state, State::Publishing) {
            None
        } else {
            Some(live.ready)
        };
        self.write.set(self.write.get().shutdown());
        if let Some(ready) = ready {
            ready.wake();
        }
        Ok(())
    }

    pub(super) fn take_signal(&self, proof: Transaction<I>) -> Signal {
        if self.transaction(proof.connection) != Some(proof) {
            return Signal::Clear;
        }
        let signal = self.signal();
        if matches!(signal, Signal::Shutdown) {
            self.write.set(WriteState::Sealed);
        }
        signal
    }

    pub(super) fn signal(&self) -> Signal {
        match self.write.get() {
            WriteState::Shutdown => Signal::Shutdown,
            WriteState::Open | WriteState::Sealed | WriteState::Close(_) => Signal::Clear,
        }
    }

    pub(super) fn mark_ready(&self, proof: Transaction<I>) {
        if self.generation.get() != proof.generation || !matches!(self.state.get(), State::Active) {
            return;
        }
        // SAFETY: Active retains the initialized publication.
        let live = *unsafe { self.publication() };
        if live.connection == proof.connection {
            live.ready.wake();
        }
    }
}

impl Generation {
    const INITIAL: Self = Self(0);

    fn advance(slot: &cell::Cell<Self>) -> Result<(), error::Open> {
        let next = slot.get().0.checked_add(1).ok_or(error::Open::Exhausted)?;
        slot.set(Self(next));
        Ok(())
    }
}

const _: () = assert!(mem::size_of::<Signal>() == mem::size_of::<bool>());
const _: () = assert!(
    mem::size_of::<Transaction<conn::Id<'static, KeyTag<0>>>>()
        == mem::size_of::<conn::Id<'static, KeyTag<0>>>() + mem::size_of::<Generation>()
);

const _: () = assert!(
    mem::size_of::<(
        State,
        MaybeUninit<Publication<'static, conn::Id<'static, KeyTag<0>>>>,
    )>() <= mem::size_of::<Publication<'static, conn::Id<'static, KeyTag<0>>>>()
        + mem::size_of::<usize>()
);
