//! Consuming terminal-state transitions.

use crate::net::error::read::{self, Read};
use std::cell;
use std::mem;
pub(in crate::net::port) enum Terminal<E> {
    Open,
    ReadClosed,
    Closing,
    Closed,
    Failed(Read<E>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::net::port) enum Phase {
    Open,
    ReadClosed,
    Closed,
    Failed,
}

pub(in crate::net::port) struct TerminalCell<E>(pub(in crate::net::port) cell::Cell<Terminal<E>>);

#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate::net::port) enum Change {
    Applied,
    Retained,
}

impl<E> TerminalCell<E> {
    pub(super) const fn open() -> Self {
        Self(cell::Cell::new(Terminal::Open))
    }

    pub(super) fn phase(&self) -> Phase {
        let terminal = self.0.replace(Terminal::Closed);
        let phase = match &terminal {
            Terminal::Open => Phase::Open,
            Terminal::ReadClosed => Phase::ReadClosed,
            Terminal::Closing | Terminal::Closed => Phase::Closed,
            Terminal::Failed(_) => Phase::Failed,
        };
        self.0.set(terminal);
        phase
    }

    pub(super) fn activate(&self) -> Change {
        let terminal = self.0.replace(Terminal::Closed);
        match terminal {
            Terminal::Open | Terminal::ReadClosed | Terminal::Closed => {
                self.0.set(Terminal::Open);
                Change::Applied
            }
            terminal @ (Terminal::Closing | Terminal::Failed(_)) => {
                self.0.set(terminal);
                Change::Retained
            }
        }
    }

    pub(super) fn eof(&self) -> Change {
        let terminal = self.0.replace(Terminal::ReadClosed);
        match terminal {
            Terminal::Open => Change::Applied,
            terminal => {
                self.0.set(terminal);
                Change::Retained
            }
        }
    }

    pub(super) fn close(&self) {
        let terminal = self.0.replace(Terminal::Closed);
        if matches!(terminal, Terminal::Failed(_)) {
            self.0.set(terminal);
        }
    }

    pub(super) fn begin_close(&self) {
        let terminal = self.0.replace(Terminal::Closing);
        if !matches!(terminal, Terminal::Open | Terminal::ReadClosed) {
            self.0.set(terminal);
        }
    }

    pub(super) fn fail_edge(&self, error: read::Edge<E>, detached: bool) -> Change {
        let terminal = self.0.replace(Terminal::Closed);
        match terminal {
            terminal @ (Terminal::Open | Terminal::ReadClosed | Terminal::Closing) if detached => {
                self.0.set(terminal);
            }
            Terminal::Open | Terminal::ReadClosed | Terminal::Closing => {
                self.0.set(Terminal::Failed(Read::Edge(error)));
            }
            Terminal::Failed(Read::Local(local)) => {
                self.0
                    .set(Terminal::Failed(Read::LocalThenEdge { local, edge: error }));
            }
            terminal => {
                self.0.set(terminal);
                return Change::Retained;
            }
        }
        Change::Applied
    }

    pub(super) fn fail_local(&self, error: read::Local) -> Change {
        match self.0.replace(Terminal::Closed) {
            Terminal::Open | Terminal::ReadClosed | Terminal::Closing => {
                self.0.set(Terminal::Failed(Read::Local(error)));
            }
            Terminal::Failed(Read::Edge(edge)) => {
                self.0
                    .set(Terminal::Failed(Read::LocalThenEdge { local: error, edge }));
            }
            terminal => {
                self.0.set(terminal);
                return Change::Retained;
            }
        }
        Change::Applied
    }

    pub(in crate::net::port) fn receive(&self) -> Terminal<E> {
        let terminal = self.0.replace(Terminal::Closed);
        self.0.set(match &terminal {
            Terminal::Open => Terminal::Open,
            Terminal::ReadClosed => Terminal::ReadClosed,
            Terminal::Closing => Terminal::Closing,
            _ => Terminal::Closed,
        });
        terminal
    }
}

const _: () = assert!(mem::size_of::<TerminalCell<()>>() == mem::size_of::<Terminal<()>>());
