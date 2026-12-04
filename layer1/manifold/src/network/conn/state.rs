use std::cell;

use dope_core::driver::{
    result::{SubmitCause, SubmitError},
    schedule::ready,
};
use crate::network::conn::Receive;
use crate::network::wire::terminal;

use crate::network::conn::slot::{
    transmit::outcome::Progress,
    types::{CloseGate, Readiness},
};

#[derive(Clone, Copy)]
enum Phase {
    Open,
    Draining,
    Closing,
}

#[derive(Clone, Copy)]
#[repr(u8)]
enum Fact {
    Discarded = 1 << 0,
    GracefulRequested = 1 << 1,
    GracefulSealed = 1 << 2,
    CancelRejected = 1 << 3,
    CancelRequested = 1 << 4,
    WriteShutdownRequested = 1 << 5,
    WriteShutdownSubmitted = 1 << 6,
    WriteShutdownComplete = 1 << 7,
}

#[repr(transparent)]
struct Flags(u8);

pub(crate) struct State {
    phase: cell::Cell<Phase>,
    pub(crate) close: Close,
    waiting: bool,
}

impl State {
    pub(super) fn new() -> Self {
        Self {
            phase: cell::Cell::new(Phase::Open),
            close: Close::new(),
            waiting: false,
        }
    }

    pub(crate) fn discard<E>(
        &mut self, recv: &mut Receive<'_>,
        end: &mut terminal::State<E>, ready: ready::Handle<'_>,
    ) {
        self.waiting = false;
        self.close.flags.set(Fact::Discarded);
        self.phase.set(Phase::Closing);
        let resumed = end.is_pending() && recv.resume_app(true).is_some();
        if matches!(end.finish_send(), terminal::Wake::Ready) || resumed {
            ready.activate();
        }
    }

    pub(in crate::network::conn) fn is_waiting(&self) -> bool {
        self.waiting
    }

    pub(in crate::network::conn) fn wait_send(&mut self, waiting: bool) {
        self.waiting = waiting;
    }

    pub(in crate::network::conn) fn idle<const CLOSE: bool>(&mut self) -> Progress {
        self.wait_send(false);
        if CLOSE {
            self.close();
            Progress::Ended
        } else {
            Progress::Idle
        }
    }

    pub(crate) fn is_closing(&self) -> bool {
        matches!(self.phase.get(), Phase::Closing)
    }

    pub(in crate::network::conn) fn close(&self) {
        self.phase.set(Phase::Closing);
    }

    pub(in crate::network::conn) fn is_draining(&self) -> bool {
        matches!(self.phase.get(), Phase::Draining)
    }

    pub(in crate::network::conn) fn drain(&mut self) {
        if matches!(self.phase.get(), Phase::Open) {
            self.phase.set(Phase::Draining);
        }
    }

    pub(in crate::network::conn) fn close_due(
        &self,
        sending: bool,
        gate: CloseGate,
    ) -> Readiness {
        if sending {
            return Readiness::Waiting;
        }
        match self.phase.get() {
            Phase::Open => Readiness::Waiting,
            Phase::Draining => match gate {
                CloseGate::Immediate => Readiness::Due,
                CloseGate::Deferred => Readiness::Waiting,
            },
            Phase::Closing => Readiness::Due,
        }
    }
}

pub(crate) struct Close {
    flags: Flags,
    pub(crate) owner: Ownership,
}

pub(crate) enum Ownership {
    Held,
    Released,
}

#[must_use]
pub(in crate::network::conn) enum Request {
    Ready,
    Discarded,
    Duplicate,
}

#[must_use]
pub(in crate::network::conn) enum Seal {
    Ready,
    Missing,
    Duplicate,
}

#[must_use]
pub(in crate::network::conn) enum Shutdown {
    Pending,
    Ready,
    Submitted,
    Complete,
}

impl Close {
    const fn new() -> Self {
        Self {
            flags: Flags::EMPTY,
            owner: Ownership::Held,
        }
    }

    pub(crate) fn is_discarded(&self) -> bool {
        self.flags.contains(Fact::Discarded)
    }

    pub(in crate::network::conn) fn can_cancel(&self) -> bool {
        !self.flags.contains(Fact::CancelRequested) && !self.flags.contains(Fact::CancelRejected)
    }

    pub(in crate::network::conn) fn deny_cancel(&mut self) {
        self.flags.set(Fact::CancelRejected);
    }

    pub(in crate::network::conn) fn mark_cancel(&mut self) {
        self.flags.set(Fact::CancelRequested);
    }

    pub(in crate::network::conn) fn request(&mut self) -> Request {
        if self.flags.contains(Fact::Discarded) {
            return Request::Discarded;
        }
        if self.flags.contains(Fact::GracefulRequested) {
            return Request::Duplicate;
        }
        self.flags.set(Fact::GracefulRequested);
        Request::Ready
    }

    pub(in crate::network::conn) fn check_seal(&self) -> Seal {
        if !self.flags.contains(Fact::GracefulRequested) {
            return Seal::Missing;
        }
        if self.flags.contains(Fact::GracefulSealed) {
            return Seal::Duplicate;
        }
        Seal::Ready
    }

    pub(in crate::network::conn) fn seal(&mut self) {
        self.flags.set(Fact::GracefulSealed);
    }

    pub(in crate::network::conn) fn shutdown(&mut self) {
        if self.flags.contains(Fact::Discarded) || self.flags.contains(Fact::WriteShutdownRequested)
        {
            return;
        }
        self.flags.set(Fact::WriteShutdownRequested);
    }

    pub(in crate::network::conn) fn is_shutting(&self) -> bool {
        self.flags.contains(Fact::WriteShutdownRequested)
            && !self.flags.contains(Fact::WriteShutdownComplete)
    }

    pub(in crate::network::conn) fn can_retry(&self, error: SubmitError) -> bool {
        error.cause() == SubmitCause::Full && self.is_shutting()
    }

    pub(in crate::network::conn) fn has_shutdown(&self) -> bool {
        self.flags.contains(Fact::WriteShutdownRequested)
    }

    pub(in crate::network::conn) fn take_write(&self) -> Shutdown {
        if !self.flags.contains(Fact::WriteShutdownRequested)
            || !self.flags.contains(Fact::GracefulSealed)
        {
            return Shutdown::Pending;
        }
        if self.flags.contains(Fact::WriteShutdownComplete) {
            return Shutdown::Complete;
        }
        if self.flags.contains(Fact::WriteShutdownSubmitted) {
            return Shutdown::Submitted;
        }
        Shutdown::Ready
    }

    pub(in crate::network::conn) fn arm_write(&mut self) {
        self.flags.set(Fact::WriteShutdownSubmitted);
    }

    pub(in crate::network::conn) fn finish_write(&mut self) {
        self.flags.set(Fact::WriteShutdownComplete);
    }
}

impl Flags {
    const EMPTY: Self = Self(0);

    fn contains(&self, fact: Fact) -> bool {
        self.0 & fact as u8 != 0
    }

    fn set(&mut self, fact: Fact) {
        self.0 |= fact as u8;
    }
}

impl Ownership {
    pub(crate) fn release(&mut self) {
        if matches!(self, Ownership::Held) {
            *self = Ownership::Released;
        }
    }
}

const _: () = {
    use std::mem;

    assert!(mem::size_of::<Close>() == mem::size_of::<Flags>() + mem::size_of::<Ownership>());
    assert!(mem::align_of::<Close>() == mem::align_of::<u8>());
    assert!(
        mem::size_of::<State>()
            == mem::size_of::<cell::Cell<Phase>>()
                + mem::size_of::<Close>()
                + mem::size_of::<bool>()
    );
    assert!(mem::align_of::<State>() == mem::align_of::<u8>());
    assert!(mem::size_of::<Request>() == 1);
    assert!(mem::size_of::<Seal>() == 1);
    assert!(mem::size_of::<Shutdown>() == 1);
};
