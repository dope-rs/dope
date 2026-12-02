use std::{cell, mem, mem::MaybeUninit};

use dope_core::driver::{route::KeyTag, schedule::ready};

use crate::{
    client::{close, conn, port::error},
    network::connection::identity,
};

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
pub(super) enum Suspension {
    Suspended,
    Stale,
}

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
    pub(super) connection: I,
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

impl<'d, I: identity::Identity> Default for Entry<'d, I> {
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
    pub(super) fn transaction(&self, conn: I) -> Option<Transaction<I>> {
        if !matches!(self.state.get(), State::Active) {
            return None;
        }
        // SAFETY: activation installed this publication before Active.
        let connection = unsafe { raw::publication(self) }.connection;
        (connection == conn).then(|| Transaction {
            connection: conn,
            generation: self.generation.get(),
        })
    }

    pub(super) fn writable(&self, conn: I) -> Option<Transaction<I>> {
        self.transaction(conn)
            .filter(|_| self.write.get().is_open())
    }

    pub(super) fn begin(&self, proof: Transaction<I>) -> Option<()> {
        if self.generation.get() != proof.generation || !self.write.get().is_open() {
            return None;
        }
        if !matches!(self.state.get(), State::Active) {
            return None;
        }
        // SAFETY: Active retains the initialized publication; this borrow ends here.
        let connection = unsafe { raw::publication(self) }.connection;
        if connection != proof.connection {
            return None;
        }
        self.state.set(State::Publishing);
        Some(())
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
        let connection = unsafe { raw::publication(self) }.connection;
        connection == proof.connection
    }

    pub(super) fn suspend(&self, proof: Transaction<I>) -> Suspension {
        if self.generation.get() != proof.generation
            || matches!(self.write.get(), WriteState::Close(_))
        {
            return Suspension::Stale;
        }
        if !matches!(self.state.get(), State::Active) {
            return Suspension::Stale;
        }
        // SAFETY: Active retains the initialized publication.
        let connection = unsafe { raw::publication(self) }.connection;
        if connection != proof.connection {
            return Suspension::Stale;
        }
        self.state.set(State::Suspended);
        Suspension::Suspended
    }

    pub(super) fn restore(&self, proof: Transaction<I>) {
        if self.generation.get() != proof.generation
            || !matches!(self.state.get(), State::Suspended)
        {
            return;
        }
        // SAFETY: Suspended retains the same activation's publication.
        let connection = unsafe { raw::publication(self) }.connection;
        if connection == proof.connection {
            self.state.set(State::Active);
        }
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
                    let connection = unsafe { raw::publication(self) }.connection;
                    connection != conn
                } => {}
            State::Active
            | State::Suspended
            | State::Publishing
            | State::Draining
            | State::Retired => {
                return Err(error::Open::Occupied);
            }
        }
        self.advance().ok_or(error::Open::Exhausted)?;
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
        let live = *unsafe { raw::publication(self) };
        if live.connection != conn {
            return;
        }
        let ready = if matches!(state, State::Publishing) {
            None
        } else {
            if matches!(state, State::Suspended) {
                let _ = self.advance();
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
        let connection = unsafe { raw::publication(self) }.connection;
        if connection != conn {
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
        let live = *unsafe { raw::publication(self) };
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
        let live = *unsafe { raw::publication(self) };
        if live.connection == proof.connection {
            live.ready.wake();
        }
    }

    pub(super) fn advance(&self) -> Option<()> {
        let next = self.generation.get().next()?;
        self.generation.set(next);
        Some(())
    }
}

pub(super) mod raw {
    use super::*;

    /// # Safety
    /// The entry is not Idle. The borrow ends before another activation.
    pub(in crate::client::port) unsafe fn publication<'a, 'd, I: identity::Identity>(
        entry: &'a Entry<'d, I>,
    ) -> &'a Publication<'d, I> {
        unsafe { (&*entry.publication.as_ptr()).assume_init_ref() }
    }
}

impl Generation {
    const INITIAL: Self = Self(0);

    const fn next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(next) => Some(Self(next)),
            None => None,
        }
    }
}

const _: () = assert!(mem::size_of::<Suspension>() == mem::size_of::<bool>());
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
