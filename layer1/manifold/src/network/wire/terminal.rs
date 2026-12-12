use std::convert::Infallible;
use std::{marker, mem};

use crate::network::conn::{Rearm, slot::recv};
use dope_core::driver::{receive::Target, schedule::ready};
use o3::base::marker::ThreadBound;

use crate::network::wire::{self, failure};

type Cause<'d, W> =
    <<W as wire::Spec>::TerminalFailure as failure::Class<W, failure::Terminal>>::Error<'d>;

/// The first wire failure and any failure while draining its terminal output.
pub struct Error<'d, W: wire::Spec + 'd> {
    cause: Cause<'d, W>,
    closing: Option<Cause<'d, W>>,
}

impl<'d, W: wire::Spec + 'd> From<Infallible> for Error<'d, W> {
    fn from(error: Infallible) -> Self {
        match error {}
    }
}

impl<'d, W: wire::Spec + 'd> Error<'d, W> {
    pub const fn from_cause(cause: Cause<'d, W>) -> Self {
        Self {
            cause,
            closing: None,
        }
    }

    pub const fn causes(&self) -> (&Cause<'d, W>, Option<&Cause<'d, W>>) {
        (&self.cause, self.closing.as_ref())
    }

    pub fn into_parts(self) -> (Cause<'d, W>, Option<Cause<'d, W>>) {
        (self.cause, self.closing)
    }
}

impl<'d, W> Error<'d, W>
where
    W: wire::Spec<TerminalFailure = failure::Never> + 'd,
{
    /// Eliminates a terminal error whose wire failure class is uninhabited.
    pub fn eliminate<T>(self) -> T {
        match self.cause {}
    }
}

/// Affine permission to record one failure while draining terminal output.
#[repr(transparent)]
pub struct Drain<'a, 'd, W: wire::Spec + 'd>(
    &'a mut Option<Cause<'d, W>>,
    marker::PhantomData<ThreadBound>,
);

impl<'d, W: wire::Spec + 'd> Drain<'_, 'd, W> {
    pub fn fail(self, cause: Cause<'d, W>) {
        *self.0 = Some(cause);
    }
}

/// The terminal state observed by a wire transition.
#[must_use]
pub enum Terminal<E> {
    Clean,
    Failed(E),
}

/// Allocation-free terminal discriminator used before the owned cause is moved.
pub enum Kind {
    /// The wire reached a clean terminal state.
    Clean,
    /// The wire retained an exact terminal failure.
    Failed,
}

enum Phase<E> {
    Open,
    Eof,
    ReadClosed,
    BothClean,
    BothFailed(E),
    RecvClean,
    RecvFailed(E),
    SendClean,
    SendFailed(E),
    Posted,
    ReadyClean,
    ReadyFailed(E),
    Done,
}

/// Connection-owned convergence state for receive and send termination.
pub struct State<E>(Phase<E>);

/// Affine permission to commit the first send-side terminal value.
pub struct Send<'a, 'd, E, R = ready::Handle<'d>> {
    state: &'a mut State<E>,
    recv: &'a mut recv::Receive<'d>,
    ready: R,
}

/// Proof that a send-side failure was committed.
#[must_use]
pub struct Failed<'a>(marker::PhantomData<&'a mut ()>);

/// Affine permission to end input or commit the first bidirectional terminal value.
pub struct Both<'a, 'd, E, R = ready::Handle<'d>> {
    state: &'a mut State<E>,
    pub(super) recv: &'a mut recv::Receive<'d>,
    ready: R,
    arm: &'a mut bool,
}

#[must_use]
pub(crate) enum Admission<T> {
    Open(T),
    Closed,
}

#[must_use]
pub(crate) enum Wake {
    Idle,
    Ready,
}

/// Directions ended by the receive transition, after its plaintext is delivered.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum End {
    /// Input ended without this transition ending output.
    /// Output may already have been closed locally.
    Read,
    /// The wire ended both directions; terminal output may still be draining.
    Both,
}

/// Receive-side observation of terminal convergence.
#[must_use]
pub enum Receive<E> {
    /// No terminal convergence is active.
    Idle,
    /// The peer direction must complete before the terminal can be delivered.
    Pending,
    Ended(End),
    Failed(E),
}

impl<'d, E, R: Target<'d>> Send<'_, 'd, E, R> {
    pub fn terminal(self, end: Terminal<E>) {
        self.state.0 = match end {
            Terminal::Clean => Phase::SendClean,
            Terminal::Failed(cause) => Phase::SendFailed(cause),
        };
        self.recv.pause();
        self.ready.activate();
    }
}

impl<'a, 'w, 'd, W: wire::Spec + 'w, R: Target<'d>> Send<'a, 'd, Error<'w, W>, R> {
    pub fn fail(self, cause: Cause<'w, W>) -> Failed<'a> {
        self.terminal(Terminal::Failed(Error::from_cause(cause)));
        Failed(marker::PhantomData)
    }
}

impl<'d, E, R: Target<'d>> Both<'_, 'd, E, R> {
    pub fn eof(self) {
        self.state.0 = Phase::Eof;
        self.recv.arm.clear(self.ready);
        self.recv.pause();
        self.ready.activate();
        *self.arm |= self.recv.has_cancel();
    }

    pub fn terminal(self, end: Terminal<E>) -> Rearm {
        self.state.0 = match end {
            Terminal::Clean => Phase::BothClean,
            Terminal::Failed(cause) => Phase::BothFailed(cause),
        };
        self.recv.pause();
        self.ready.activate();
        *self.arm |= self.recv.has_cancel();
        Rearm::from_needed(*self.arm)
    }
}

impl<'d, W: wire::Spec + 'd> State<Error<'d, W>> {
    pub(crate) fn drain(&mut self) -> Option<Drain<'_, 'd, W>> {
        match &mut self.0 {
            Phase::BothFailed(error) | Phase::SendFailed(error) if error.closing.is_none() => {
                Some(Drain(&mut error.closing, marker::PhantomData))
            }
            _ => None,
        }
    }
}

impl<E> State<E> {
    pub(crate) const fn open() -> Self {
        Self(Phase::Open)
    }

    pub(crate) fn send<'a, 'd, R: Target<'d>>(
        &'a mut self,
        recv: &'a mut recv::Receive<'d>,
        ready: R,
    ) -> Admission<Send<'a, 'd, E, R>> {
        if matches!(&self.0, Phase::Open | Phase::Eof | Phase::ReadClosed) {
            Admission::Open(Send {
                state: self,
                recv,
                ready,
            })
        } else {
            Admission::Closed
        }
    }

    pub(crate) fn both<'a, 'd, R: Target<'d>>(
        &'a mut self,
        discard: bool,
        recv: &'a mut recv::Receive<'d>,
        ready: R,
        arm: &'a mut bool,
    ) -> Admission<Both<'a, 'd, E, R>> {
        if !discard && self.is_open() {
            Admission::Open(Both {
                state: self,
                recv,
                ready,
                arm,
            })
        } else {
            Admission::Closed
        }
    }

    fn is_open(&self) -> bool {
        matches!(&self.0, Phase::Open)
    }

    /// Stops further wire input while preserving the send direction.
    pub const fn is_read_done(&self) -> bool {
        matches!(&self.0, Phase::Eof | Phase::ReadClosed)
    }

    /// Reports an input end which still follows the produced plaintext.
    pub const fn has_eof(&self) -> bool {
        matches!(&self.0, Phase::Eof)
    }

    /// Commits receive completion and polls any now-deliverable terminal state.
    pub fn finish_recv(&mut self) -> Receive<E> {
        match self.0 {
            Phase::Open | Phase::ReadClosed | Phase::Done => return Receive::Idle,
            Phase::Posted | Phase::SendFailed(_) => return Receive::Pending,
            Phase::Eof => {
                self.0 = Phase::ReadClosed;
                return Receive::Ended(End::Read);
            }
            Phase::BothClean | Phase::SendClean => {
                self.0 = Phase::Posted;
                return Receive::Ended(End::Both);
            }
            Phase::RecvClean
            | Phase::ReadyClean
            | Phase::RecvFailed(_)
            | Phase::ReadyFailed(_)
            | Phase::BothFailed(_) => {}
        }
        match mem::replace(&mut self.0, Phase::Done) {
            Phase::BothFailed(cause) => {
                self.0 = Phase::SendFailed(cause);
                Receive::Pending
            }
            Phase::RecvFailed(cause) | Phase::ReadyFailed(cause) => Receive::Failed(cause),
            _ => Receive::Ended(End::Both),
        }
    }

    pub(crate) fn finish_send(&mut self) -> Wake {
        match mem::replace(&mut self.0, Phase::Open) {
            Phase::Open => Wake::Idle,
            phase @ (Phase::Eof | Phase::ReadClosed | Phase::Done) => {
                self.0 = phase;
                Wake::Idle
            }
            Phase::BothClean | Phase::RecvClean => {
                self.0 = Phase::RecvClean;
                Wake::Idle
            }
            Phase::BothFailed(cause) | Phase::RecvFailed(cause) => {
                self.0 = Phase::RecvFailed(cause);
                Wake::Idle
            }
            Phase::SendClean | Phase::ReadyClean => {
                self.0 = Phase::ReadyClean;
                Wake::Ready
            }
            Phase::SendFailed(cause) | Phase::ReadyFailed(cause) => {
                self.0 = Phase::ReadyFailed(cause);
                Wake::Ready
            }
            Phase::Posted => {
                self.0 = Phase::Done;
                Wake::Ready
            }
        }
    }

    /// Returns whether terminal send work remains owned by the connection.
    pub const fn has_send(&self) -> bool {
        matches!(
            &self.0,
            Phase::BothFailed(_) | Phase::SendFailed(_) | Phase::Posted
        )
    }

    /// Returns whether input notification or terminal convergence is still pending.
    pub const fn is_pending(&self) -> bool {
        !matches!(&self.0, Phase::Open | Phase::ReadClosed | Phase::Done)
    }

    /// Returns whether both directions completed terminal convergence.
    pub const fn is_done(&self) -> bool {
        matches!(&self.0, Phase::Done)
    }

    /// Returns the retained terminal class while convergence is active.
    pub const fn kind(&self) -> Option<Kind> {
        match &self.0 {
            Phase::Open | Phase::Eof | Phase::ReadClosed | Phase::Done => None,
            Phase::BothClean
            | Phase::RecvClean
            | Phase::SendClean
            | Phase::Posted
            | Phase::ReadyClean => Some(Kind::Clean),
            Phase::BothFailed(_)
            | Phase::RecvFailed(_)
            | Phase::SendFailed(_)
            | Phase::ReadyFailed(_) => Some(Kind::Failed),
        }
    }
}

const _: () = assert!(mem::size_of::<Wake>() == 1);
const _: () =
    assert!(mem::size_of::<Drain<'static, 'static, wire::Identity>>() == mem::size_of::<usize>());
const _: () = assert!(
    mem::size_of::<Send<'static, 'static, ()>>()
        == 2 * mem::size_of::<usize>() + mem::size_of::<ready::Handle<'static>>()
);
const _: () = assert!(
    mem::size_of::<Both<'static, 'static, ()>>()
        == 3 * mem::size_of::<usize>() + mem::size_of::<ready::Handle<'static>>()
);
const _: () = assert!(
    mem::size_of::<Admission<Send<'static, 'static, ()>>>()
        == mem::size_of::<Send<'static, 'static, ()>>()
);
const _: () = assert!(mem::size_of::<State<usize>>() <= 2 * mem::size_of::<usize>());
