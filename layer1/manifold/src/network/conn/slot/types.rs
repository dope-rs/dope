use std::{ops, task::Poll};

use dope_core::driver::{
    self,
    receive::{Absent, Registration, Stale},
    result,
    retained::flight,
    route::{self, Identity},
    schedule::ready,
};
use receive::discard;

use crate::network::conn::slot::transmit::direct;
use crate::network::conn::{Duplex, Rearm, pool, setup};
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
    pub(crate) engine: Duplex<'d, <W::Receive as receive::Policy<W>>::Discard>,
    /// Wire terminal state retained until both directions settle.
    pub(crate) terminal: terminal::State<terminal::Error<'w, W>>,
    pub(crate) wire: W::Connection<'w, ID>,
    pub(crate) send: W::SendStorage<'w>,
    pub(crate) key: pool::Key<'d, ID>,
}

pub struct Entry<'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w, S>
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
    pub(crate) fn is_recv_done(&self) -> bool {
        self.engine.is_closing() || self.terminal.is_read_done()
    }

    pub fn protocol(&self) -> Poll<Option<&[u8]>> {
        W::negotiated_protocol::<ID>(&self.wire)
    }

    pub fn wake_target(&self) -> ready::Target<'d> {
        self.engine.wake_target()
    }

    pub fn is_closing(&self) -> bool {
        self.engine.is_draining() || self.engine.is_closing()
    }

    pub(crate) const fn wire(&self) -> &W::Connection<'w, ID> {
        &self.wire
    }

    pub(crate) fn close_due(&self, gate: CloseGate) -> Readiness {
        if self.terminal.is_pending()
            || (self.engine.is_draining()
                && <<W::Receive as receive::Policy<W>>::Discard as discard::Policy>::is_pending(
                    &self.engine.discard,
                ))
        {
            return Readiness::Waiting;
        }
        self.engine
            .lifecycle
            .close_due(self.engine.active.get().is_some(), gate)
    }

    pub(crate) fn discard(&mut self) {
        self.engine.lifecycle.discard(
            &mut self.engine.recv,
            &mut self.terminal,
            self.engine.establish.ready_handle(),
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

    pub(crate) fn close_after(&mut self) {
        self.engine.lifecycle.drain();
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
    pub(crate) fn io(&self) -> &Duplex<'d, <W::Receive as receive::Policy<W>>::Discard> {
        &self.engine
    }
}

impl<'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w> Control<'w, 'd, ID, W>
where
    'd: 'w,
{
    pub(crate) fn key(&self) -> pool::Key<'d, ID> {
        self.key
    }

    pub(crate) fn send_status(&self) -> direct::Status<'_, 'w, 'd, ID, W> {
        direct::Status::new(self)
    }

    /// Starts discarding receive bytes when the wire policy supports it.
    pub(crate) fn try_discard(&mut self, prefix: discard::Prefix) -> discard::Start {
        if self.engine.is_closing() {
            return discard::Start::Closing;
        }
        <<W::Receive as receive::Policy<W>>::Discard as discard::Policy>::begin(
            &mut self.engine.discard,
            prefix,
        )
    }

    pub(crate) fn submit_recv<const RETRY: bool>(
        &mut self,
        target: route::Target<'d, ID>,
        slots: &flight::raw::Slots<'d, ID>,
        ctx: &mut driver::Local<'d>,
    ) -> Result<Rearm, result::SubmitError> {
        if RETRY && !self.engine.recv.is_armable(self.is_recv_done()) {
            return Ok(Rearm::Idle);
        }
        if self.engine.recv.is_armed() || (!RETRY && self.is_recv_done()) {
            return Ok(Rearm::Idle);
        }
        let recv = &mut self.engine.recv;
        if !RETRY && recv.is_paused() {
            recv.defer();
            return Ok(Rearm::Idle);
        }
        let probe = match self.engine.recv.exhaustion().bind() {
            Some(resume) => {
                let target = self.engine.establish.ready_handle().target();
                match Registration::try_acquire(target).map(Registration::resume) {
                    Ok(Ok(Poll::Ready(probe))) => {
                        resume.commit();
                        Some(probe)
                    }
                    Ok(Ok(Poll::Pending)) => {
                        resume.wait();
                        return Ok(Rearm::Idle);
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
            return Ok(Rearm::Idle);
        };
        let op = match slots.recv(&mut *ctx, fd, target) {
            Ok(op) => op,
            Err(error) => match error.cause() {
                result::SubmitCause::Full => {
                    self.engine.recv.defer();
                    return Ok(Rearm::Needed);
                }
                result::SubmitCause::IdentityExhausted => {
                    self.discard();
                    return Err(error);
                }
            },
        };
        self.engine.recv.armed(op);
        if let Some(probe) = probe {
            probe.commit();
        }
        Ok(Rearm::Idle)
    }
}

impl<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w, S> Entry<'w, 'd, ID, W, S> {
    pub(crate) fn new(
        setup: setup::Setup<'d>,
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

    pub fn split(&mut self) -> (&mut S, &mut Control<'w, 'd, ID, W>) {
        (&mut self.state, &mut self.control)
    }
}

impl<'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w, S> ops::Deref for Entry<'w, 'd, ID, W, S>
where
    'd: 'w,
{
    type Target = Control<'w, 'd, ID, W>;

    fn deref(&self) -> &Self::Target {
        &self.control
    }
}

impl<'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w, S> ops::DerefMut for Entry<'w, 'd, ID, W, S>
where
    'd: 'w,
{
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.control
    }
}

const _: () = assert!(std::mem::size_of::<Demand>() == 1);
