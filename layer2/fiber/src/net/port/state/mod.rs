use crate::core::driver::schedule::ready::wake::store;
use crate::net::error;
use crate::net::error::read;
use crate::net::port;
use crate::net::port::entry;
use crate::net::port::result;
use dope::manifold::network::conn::event;
use std::cell;
use std::mem;
pub(in crate::net) struct State<'d, E> {
    pub(super) terminal: TerminalCell<E>,
    pub(super) input: cell::UnsafeCell<port::State>,
    pub(super) recv: store::Slot<'d>,
    pub(in crate::net) send: store::Slot<'d>,
    pub(super) detached: cell::Cell<bool>,
}

mod terminal;

pub(super) use terminal::{Change, Phase, Terminal, TerminalCell};

pub(super) enum SendError {
    Closed,
    Failed,
}

pub(crate) enum Push<R> {
    Added,
    Closed(R),
    Failed(R),
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Detach {
    First,
    Repeated,
}

impl<E> Default for State<'_, E> {
    fn default() -> Self {
        use std::cell::Cell;

        Self {
            terminal: TerminalCell::open(),
            input: cell::UnsafeCell::new(port::State::default()),
            recv: store::Slot::empty(),
            send: store::Slot::empty(),
            detached: Cell::new(false),
        }
    }
}

impl<'d, E> State<'d, E> {
    pub(super) fn activate(&self) -> Change {
        if self.terminal.activate() == Change::Retained {
            return Change::Retained;
        }
        self.recv.clear();
        self.send.clear();
        self.detached.set(false);
        Change::Applied
    }

    pub(super) fn is_empty(&self) -> bool {
        // SAFETY: mutation is synchronous and never lends a payload reference.
        unsafe { &*self.input.get() }.queue.is_empty()
    }

    pub(crate) fn eof(&self) {
        if self.terminal.eof() == Change::Applied {
            self.recv.wake_once();
        }
    }

    /// The attached I/O owner retains its write half after input ends.
    pub(crate) fn is_held(&self) -> bool {
        self.terminal.phase() == Phase::ReadClosed && !self.detached.get()
    }

    pub(crate) fn close(&self) {
        self.terminal.close();
        self.recv.wake_once();
        self.send.wake_once();
    }

    /// Releases the half-close gate while final transport retirement owns the outcome.
    pub(crate) fn begin_close(&self) {
        self.terminal.begin_close();
        self.send.wake_once();
    }

    pub(crate) fn fail_receive(&self, error: event::ParkError) {
        if self.detached.get() {
            return;
        }
        if self.terminal.fail_local(error.into()) == Change::Retained {
            return;
        }
        self.recv.wake_once();
        self.send.wake_once();
    }

    pub(crate) fn fail_edge(&self, error: read::Edge<E>) {
        if self.terminal.fail_edge(error, self.detached.get()) == Change::Retained {
            return;
        }
        self.recv.wake_once();
        self.send.wake_once();
    }

    pub(crate) fn detach(&self) -> Detach {
        if !self.detached.replace(true) {
            self.terminal.retire();
            Detach::First
        } else {
            Detach::Repeated
        }
    }

    pub(super) fn send_status(&self, pending: entry::Presence) -> result::SendStatus<'d> {
        use crate::net::port::result::SendStatus;
        let terminal = self.terminal.phase();
        if terminal == Phase::Failed {
            return SendStatus::Failed(error::Write::ConnectionFailed { payload: None });
        }
        match pending {
            entry::Presence::Absent => SendStatus::Complete,
            entry::Presence::Present if terminal == Phase::Closed => {
                SendStatus::Failed(error::Write::ConnectionClosed { payload: None })
            }
            entry::Presence::Present => SendStatus::Pending,
        }
    }

    pub(super) fn start_send(&self) -> Result<(), SendError> {
        match self.terminal.phase() {
            Phase::Open | Phase::ReadClosed => Ok(()),
            Phase::Closed => Err(SendError::Closed),
            Phase::Failed => Err(SendError::Failed),
        }
    }
}

const _: () = assert!(mem::size_of::<Phase>() == 1);
