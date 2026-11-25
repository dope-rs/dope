use std::{ops, task::Poll};

use dope_core::{
    driver::{
        self,
        receive::{Absent, Registration, Stale},
        result,
        retained::flight,
        route::{self, Identity},
    },
    io::event::net::recv,
};
use receive::discard;

use crate::network::connection::{duplex, pool, slot};
use crate::network::connection::slot::recv::Capture;
use crate::network::connection::slot::transmit::direct;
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

/// Exact close-readiness result produced by the connection lifecycle.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Readiness {
    /// The connection may perform its close transition.
    Due,
    /// Connection-owned or application-owned work still prevents closing.
    Waiting,
}

const _: () = assert!(std::mem::size_of::<Readiness>() == 1);

pub struct Control<'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w>
where
    'd: 'w,
{
    pub(crate) engine: slot::Engine<'d, ID, W>,
    /// Wire terminal state retained until both directions settle.
    pub terminal: terminal::State<terminal::Error<'w, W>>,
    pub(in crate::network::connection) wire: W::Connection<'w, ID>,
    pub(in crate::network::connection) send: W::SendStorage<'w>,
    pub(in crate::network::connection) key: pool::Key<'d, ID>,
}

pub struct Connection<'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w, S>
where
    'd: 'w,
{
    pub(crate) control: Control<'w, 'd, ID, W>,
    pub state: S,
}

impl<'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w> Control<'w, 'd, ID, W>
where
    'd: 'w,
{
    pub(crate) fn new(
        setup: crate::network::connection::setup::Setup<'d, ID>,
        wire: W::Connection<'w, ID>,
        send: W::SendStorage<'w>,
        key: pool::Key<'d, ID>,
    ) -> Self {
        Self {
            engine: duplex::Duplex::new(setup),
            terminal: terminal::State::open(),
            wire,
            send,
            key,
        }
    }

    pub fn is_closing(&self) -> bool {
        self.engine.operations.lifecycle.is_closing()
    }

    /// Retains application ownership until the native close owner releases it.
    pub fn has_owner(&self) -> bool {
        matches!(
            self.engine.operations.lifecycle.close.owner,
            duplex::state::Ownership::Held
        )
    }

    pub(in crate::network::connection) fn is_recv_done(&self) -> bool {
        self.is_closing() || self.terminal.is_read_done()
    }

    /// Reports a receive continuation still owned by the application.
    pub const fn is_app_held(&self) -> bool {
        self.engine.operations.recv.is_app_held()
    }

    pub fn is_connected(&self) -> bool {
        self.engine.establish.established().is_some()
    }

    pub const fn wire(&self) -> &W::Connection<'w, ID> {
        &self.wire
    }

    pub fn close_due(&self, gate: CloseGate) -> Readiness {
        if self.terminal.is_pending()
            || (self.is_draining()
                && <<W::Receive as receive::Policy<W>>::Discard as discard::Policy>::is_pending(
                    &self.engine.discard,
                ))
        {
            return Readiness::Waiting;
        }
        self.engine
            .operations
            .lifecycle
            .close_due(self.engine.operations.sending.is_inflight(), gate)
    }

    pub fn discard(&mut self) {
        self.engine.discard(&mut self.terminal);
    }

    pub fn is_discarded(&self) -> bool {
        self.engine.operations.lifecycle.close.is_discarded()
    }

    /// Classifies the next connection-owned control operation.
    pub fn demand(&self) -> Demand {
        if self.is_discarded() {
            Demand::Discard
        } else if self.terminal.has_send() {
            Demand::Terminal
        } else if self.terminal.kind().is_some() {
            Demand::Barrier
        } else if self.is_closing() {
            Demand::Close
        } else {
            Demand::Continue
        }
    }

    pub fn close_after(&mut self) {
        self.engine.operations.lifecycle.drain();
    }

    pub fn is_draining(&self) -> bool {
        self.engine.operations.lifecycle.is_draining()
    }

    /// Ends a raw discard when receive EOF or an explicit deadline cancels it.
    pub fn end_discard(&mut self) {
        self.engine.discard =
            <<W::Receive as receive::Policy<W>>::Discard as discard::Policy>::STATE;
    }

    pub fn shutdown(&mut self) {
        self.engine.operations.lifecycle.close.shutdown();
    }

    /// Borrows the connection's readiness and lifecycle capabilities.
    pub fn io(&self) -> slot::Io<'_, 'd, ID, W> {
        slot::Io::new(&self.engine)
    }
}

impl<'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w> Control<'w, 'd, ID, W>
where
    'd: 'w,
{
    pub fn key(&self) -> pool::Key<'d, ID> {
        self.key
    }

    pub fn send_status(&self) -> direct::Status<'_, 'w, 'd, ID, W> {
        direct::Status::new(self)
    }

    /// Starts discarding receive bytes when the wire policy supports it.
    pub fn try_discard(&mut self, prefix: discard::Prefix) -> discard::Start {
        if self.engine.operations.lifecycle.is_closing() {
            return discard::Start::Closing;
        }
        <<W::Receive as receive::Policy<W>>::Discard as discard::Policy>::begin(
            &mut self.engine.discard,
            prefix,
        )
    }

    #[inline]
    pub(crate) fn submit_recv<const RETRY: bool>(
        &mut self,
        target: route::Target<'d, ID>,
        slots: &flight::Slots<'d, ID>,
        ctx: &mut driver::Context<'_, 'd>,
    ) -> Result<duplex::Rearm, result::SubmitError> {
        if RETRY && let Some(rearm) = self.engine.operations.recv.stop_pending(ctx) {
            return Ok(rearm);
        }
        if RETRY && !self.engine.operations.recv.is_armable(self.is_recv_done()) {
            return Ok(duplex::Rearm::Idle);
        }
        if self.engine.operations.recv.is_armed() || (!RETRY && self.is_recv_done()) {
            return Ok(duplex::Rearm::Idle);
        }
        let recv = &mut self.engine.operations.recv;
        if !RETRY && recv.is_paused() {
            recv.defer();
            return Ok(duplex::Rearm::Idle);
        }
        self.post_recv(target, slots, ctx)
    }

    fn post_recv(
        &mut self,
        target: route::Target<'d, ID>,
        slots: &flight::Slots<'d, ID>,
        ctx: &mut driver::Context<'_, 'd>,
    ) -> Result<duplex::Rearm, result::SubmitError> {
        let probe = match self.engine.operations.recv.exhaustion().bind() {
            Some(resume) => {
                let target = self.engine.establish.ready_handle().target();
                match Registration::try_acquire(target).map(Registration::resume) {
                    Ok(Ok(Poll::Ready(probe))) => {
                        resume.commit();
                        Some(probe)
                    }
                    Ok(Ok(Poll::Pending)) => {
                        resume.wait();
                        return Ok(duplex::Rearm::Idle);
                    }
                    Ok(Err(Stale)) | Err(Absent) => {
                        resume.cancel();
                        None
                    }
                }
            }
            None => None,
        };
        let Some(fd) = self.engine.fd() else {
            return Ok(duplex::Rearm::Idle);
        };
        let op = match slots.recv(ctx.reborrow(), fd, target) {
            Ok(op) => op,
            Err(error) => match error.cause() {
                result::SubmitCause::Full => {
                    self.engine.operations.recv.defer();
                    return Ok(duplex::Rearm::Needed);
                }
                result::SubmitCause::IdentityExhausted => {
                    self.discard();
                    return Err(error);
                }
            },
        };
        self.engine.operations.arm_recv(op);
        if let Some(probe) = probe {
            probe.commit();
        }
        Ok(duplex::Rearm::Idle)
    }
}

impl<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w, S> Connection<'w, 'd, ID, W, S> {
    pub fn split(&mut self) -> (&mut S, &mut Control<'w, 'd, ID, W>) {
        (&mut self.state, &mut self.control)
    }
}

impl<'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w, S> ops::Deref for Connection<'w, 'd, ID, W, S>
where
    'd: 'w,
{
    type Target = Control<'w, 'd, ID, W>;

    fn deref(&self) -> &Self::Target {
        &self.control
    }
}

impl<'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w, S> ops::DerefMut
    for Connection<'w, 'd, ID, W, S>
where
    'd: 'w,
{
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.control
    }
}

const _: () = assert!(std::mem::size_of::<Demand>() == 1);

impl<'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w> Control<'w, 'd, ID, W>
where
    'd: 'w,
{
    pub(in crate::network::connection) fn recv_eof(&mut self) -> slot::Control {
        if self.terminal.is_read_done() {
            return slot::Control::NoChunk { needs_rearm: false };
        }
        <<W::Receive as receive::Policy<W>>::Eof as Capture<W>>::capture(self);
        slot::Control::Eof
    }

    pub(in crate::network::connection) fn cancelled(&mut self, end: bool, arm: bool) -> slot::Control {
        let close = self.engine.operations.lifecycle.is_closing();
        if end && close {
            slot::Control::Cancelled
        } else {
            slot::Control::NoChunk { needs_rearm: arm }
        }
    }

    pub(in crate::network::connection) fn recv_failed(&mut self, error: dope_core::Errno) -> slot::Control {
        self.discard();
        slot::Control::Failed(error)
    }

    pub(in crate::network::connection) fn retire_recv(
        &mut self,
        done: recv::Control<'d>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<(), dope_core::Errno> {
        match &done {
            recv::Control::Eof(_) => {
                if !self.terminal.is_done() {
                    self.recv_eof();
                }
            }
            recv::Control::Cancelled(_) => {}
            recv::Control::Exhausted(_) | recv::Control::Starved(_) => driver.reclaim(done.rejoin()),
            recv::Control::Failed(error) => {
                self.discard();
                return Err(*error.value());
            }
        }
        Ok(())
    }
}
