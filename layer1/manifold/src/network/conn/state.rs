use std::cell;

use crate::network::conn::{Cause, Receive};
use crate::network::wire::{self, terminal};
use dope_core::driver::{
    receive::Target,
    result::{SubmitCause, SubmitError},
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Closing {
    Drain,
    Immediate,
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

pub(crate) struct Lifecycle {
    closing: cell::Cell<u8>,
    pub(crate) close: Close,
    waiting: bool,
}

impl Lifecycle {
    pub(super) fn new() -> Self {
        Self {
            closing: cell::Cell::new(0),
            close: Close::new(),
            waiting: false,
        }
    }

    pub(crate) fn discard<'w, 'd, W: wire::Spec + 'w>(
        &mut self,
        recv: &mut Receive<'d>,
        end: &mut terminal::State<terminal::Error<'w, W>>,
        ready: impl Target<'d>,
        cause: Cause,
    ) {
        self.wait_send::<W>(false);
        self.close.flags.set(Fact::Discarded);
        self.close(cause);
        let resumed = end.is_pending() && recv.resume_app(true).is_some();
        if matches!(end.finish_send(), terminal::Wake::Ready) || resumed {
            ready.activate();
        }
    }

    pub(in crate::network::conn) fn is_waiting<W: wire::Spec>(&self) -> bool {
        W::SEND_CAN_WAIT && self.waiting
    }

    pub(in crate::network::conn) fn wait_send<W: wire::Spec>(&mut self, waiting: bool) {
        if W::SEND_CAN_WAIT {
            self.waiting = waiting;
        }
    }

    pub(crate) fn is_closing(&self) -> bool {
        self.closing.get() >= Cause::IMMEDIATE
    }

    pub(in crate::network::conn) fn close(&self, cause: Cause) -> Cause {
        let held = match self.closing.get() {
            0 => cause as u8,
            held => held,
        };
        self.closing.set(held | Cause::IMMEDIATE);
        self.cause().unwrap_or(cause)
    }

    pub(in crate::network::conn) fn is_draining(&self) -> bool {
        matches!(self.closing.get(), 1..Cause::IMMEDIATE)
    }

    pub(in crate::network::conn) fn drain(&mut self, cause: Cause) {
        if self.closing.get() == 0 {
            self.closing.set(cause as u8);
        }
    }

    pub(in crate::network::conn) fn closing(&self) -> Option<Closing> {
        match self.closing.get() {
            0 => None,
            1..Cause::IMMEDIATE => Some(Closing::Drain),
            _ => Some(Closing::Immediate),
        }
    }

    pub(crate) fn cause(&self) -> Option<Cause> {
        let class = usize::from(self.closing.get() & !Cause::IMMEDIATE);
        Cause::ALL.get(class.wrapping_sub(1)).copied()
    }
}

pub struct Close {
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

    pub(in crate::network::conn) fn can_seal(&self) -> bool {
        self.flags.contains(Fact::GracefulRequested) && !self.flags.contains(Fact::GracefulSealed)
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
        mem::size_of::<Lifecycle>()
            == mem::size_of::<u8>() + mem::size_of::<Close>() + mem::size_of::<bool>()
    );
    assert!(mem::align_of::<Lifecycle>() == mem::align_of::<u8>());
    assert!(Cause::ALL.len() < Cause::IMMEDIATE as usize);
    assert!(mem::size_of::<Option<Cause>>() == 1);
    assert!(mem::size_of::<Request>() == 1);
    assert!(mem::size_of::<Shutdown>() == 1);
};
