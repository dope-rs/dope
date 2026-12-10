use std::{ops, task::Poll};

use dope_core::{
    driver::{route::Identity, schedule::ready},
    io::transfer,
};
use receive::discard;

use crate::network::conn::slot::transmit::direct;
use crate::network::conn::{Cause, Duplex, Setup, pool, setup::Native, state::Closing};
use crate::network::wire;
use crate::network::wire::{receive, terminal};

/// Connection-owned control work, ordered independently of endpoint policy.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Demand {
    /// Tear the connection down without further wire work.
    Discard,
    /// Submit the retained terminal record.
    Terminal,
    /// Wait for the submitted terminal record to complete.
    Barrier,
    /// Close the connection after outstanding work completes.
    Close,
    /// Continue ordinary connection work.
    Continue,
}

/// Application gate that controls when a draining connection may close.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum CloseGate {
    /// Close as soon as all connection-owned work settles.
    Immediate,
    /// Keep a draining connection open while application work is held.
    Deferred,
}

const _: () = assert!(std::mem::size_of::<CloseGate>() == 1);

pub struct Control<'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w, N = Setup<'d>>
where
    'd: 'w,
{
    pub(crate) engine: Duplex<'d, <W::Receive as receive::Policy<W>>::Discard, N>,
    /// Wire terminal state retained until both directions settle.
    pub(crate) terminal: terminal::State<terminal::Error<'w, W>>,
    pub(crate) wire: W::Connection<'w, ID>,
    pub(crate) send: W::SendStorage<'w>,
    pub(crate) key: pool::Key<'d, ID>,
}

pub struct Entry<'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w, S, N = Setup<'d>>
where
    'd: 'w,
{
    pub(crate) control: Control<'w, 'd, ID, W, N>,
    pub state: S,
}

impl<'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w, N: Native<'d>> Control<'w, 'd, ID, W, N> {
    pub(crate) fn can_replay(&self) -> bool {
        !self.terminal.has_eof() && (!self.engine.recv.is_paused() || self.terminal.is_read_done())
    }

    pub(crate) fn is_recv_done(&self) -> bool {
        self.engine.is_closing() || self.terminal.is_read_done()
    }

    pub fn protocol(&self) -> Poll<Option<&[u8]>> {
        W::protocol::<ID>(&self.wire)
    }

    pub fn wake_target(&self) -> ready::Target<'d> {
        self.engine.wake_target()
    }

    pub fn is_closing(&self) -> bool {
        self.engine.lifecycle.closing().is_some()
    }

    pub(crate) fn close_status(&self) -> Option<(Closing, bool)> {
        let mode = self.engine.lifecycle.closing()?;
        let ready = !self.terminal.is_pending()
            && (mode != Closing::Drain
                || !<<W::Receive as receive::Policy<W>>::Discard as discard::Policy>::is_pending(
                    &self.engine.discard,
                ))
            && self.engine.active.get().is_none();
        Some((mode, ready))
    }

    pub(crate) fn discard(&mut self, cause: Cause) {
        self.engine.lifecycle.discard::<W>(
            &mut self.engine.recv,
            &mut self.terminal,
            self.engine.establish.receiver(),
            cause,
        );
    }

    /// Classifies the next connection-owned control operation.
    pub(crate) fn demand(&self) -> Demand {
        if self.engine.is_discarded() {
            Demand::Discard
        } else if self.terminal.has_send() {
            Demand::Terminal
        } else if self.terminal.kind().is_some() {
            Demand::Barrier
        } else if self.engine.is_closing() {
            Demand::Close
        } else {
            Demand::Continue
        }
    }

    pub(crate) fn close_after(&mut self, cause: Cause) {
        self.engine.lifecycle.drain(cause);
    }

    /// Ends a raw discard when receive EOF or an explicit deadline cancels it.
    pub(crate) fn end_discard(&mut self) {
        self.engine.discard =
            <<W::Receive as receive::Policy<W>>::Discard as discard::Policy>::STATE;
    }

    pub(crate) fn shutdown(&mut self) {
        self.engine.lifecycle.close.shutdown();
    }

    /// Borrows the connection's readiness and lifecycle capabilities.
    pub(crate) fn io(&self) -> &Duplex<'d, <W::Receive as receive::Policy<W>>::Discard, N> {
        &self.engine
    }
}

impl<'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w, N: Native<'d>> Control<'w, 'd, ID, W, N> {
    pub(crate) fn key(&self) -> pool::Key<'d, ID> {
        self.key
    }

    pub(crate) fn send_status(&self) -> direct::Status<'_, 'w, 'd, ID, W, false, N> {
        direct::Status::new(self)
    }

    /// Starts discarding receive bytes when the wire policy supports it.
    pub(crate) fn try_discard(&mut self, prefix: transfer::NonZero) -> discard::Start {
        if self.engine.is_closing() {
            return discard::Start::Closing;
        }
        <<W::Receive as receive::Policy<W>>::Discard as discard::Policy>::begin(
            &mut self.engine.discard,
            prefix,
        )
    }
}

impl<'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w, S, N> Entry<'w, 'd, ID, W, S, N> {
    pub(crate) fn new(
        setup: N,
        wire: W::Connection<'w, ID>,
        send: W::SendStorage<'w>,
        key: pool::Key<'d, ID>,
        state: S,
    ) -> Self {
        Self {
            control: Control {
                engine: Duplex::new(setup),
                terminal: terminal::State::open(),
                wire,
                send,
                key,
            },
            state,
        }
    }
}

impl<'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w, S, N> ops::Deref
    for Entry<'w, 'd, ID, W, S, N>
{
    type Target = Control<'w, 'd, ID, W, N>;

    fn deref(&self) -> &Self::Target {
        &self.control
    }
}

impl<'w, ID: Identity + 'w, W: wire::Spec + 'w, S, N> ops::DerefMut for Entry<'w, '_, ID, W, S, N> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.control
    }
}

const _: () = assert!(std::mem::size_of::<Demand>() == 1);
