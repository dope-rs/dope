use crate::io::{reactor::complete, socket::addr};
pub mod accept;
mod check;
pub mod cleanup;
mod failure;
pub mod receive;
pub mod session;
pub use check::Check;
pub use failure::Failure;

/// Exact syscall or local-address failure while constructing probe sockets.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Creation {
    Syscall(crate::Errno),
    Local(addr::Local<crate::Errno>),
}

impl From<crate::Errno> for Creation {
    fn from(error: crate::Errno) -> Self {
        Self::Syscall(error)
    }
}

impl From<addr::Local<crate::Errno>> for Creation {
    fn from(error: addr::Local<crate::Errno>) -> Self {
        Self::Local(error)
    }
}

/// A probe operation and its exact syscall failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Syscall<P, E> {
    pub probe: P,
    pub error: E,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Probe {
    Ring = 0,
    DirectSocket = 1,
    SocketOption = 2,
    CloseDirectSocket = 3,
    Receive = 4,
    ReceiveMessage = 5,
    DirectAccept = 6,
    CloseDirectAccept = 7,
    DirectAcceptMultishot = 8,
    CloseDirectAcceptMultishot = 9,
    RegisterAcceptListener = 10,
    ReleaseAcceptListener = 11,
}

impl From<Probe> for u64 {
    fn from(probe: Probe) -> Self {
        probe as Self
    }
}

impl Probe {
    pub fn token<T: complete::Token>(self) -> T {
        T::decode(u64::from(self))
    }

    pub fn cancel<T: complete::Token>(self) -> T {
        T::decode((248_u64 << 56) | u64::from(self))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Removed<P, E> {
    Receive { mode: receive::Mode, error: E },
    Release(Syscall<P, E>),
}

use o3::base::num::bounded;

/// Exact kernel or completion evidence that stopped a capability canary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cause<P, O, E> {
    Enter {
        probe: P,
        error: E,
    },
    Missing(P),
    Unexpected {
        probe: P,
        observed: O,
    },
    Residual {
        probe: P,
        submit: bounded::raw::U32<0, { u32::MAX }>,
        complete: bounded::raw::U32<0, { u32::MAX }>,
    },
    Check(Failure<P, O>),
}

impl<P, O: Copy, E> Cause<P, O, E> {
    /// Returns only evidence whose completion remains at the queue head.
    pub fn unread(&self) -> Option<O> {
        match self {
            Self::Unexpected { observed, .. } => Some(*observed),
            Self::Check(failure) => failure.unread(),
            Self::Enter { .. } | Self::Missing(_) | Self::Residual { .. } => None,
        }
    }
}

/// The owner is returned only after the kernel reports terminal completion.
#[derive(Debug)]
#[must_use = "a submitted operation must be completed or canceled"]
pub enum State<S, W> {
    Idle(S),
    Active(W),
}

/// A stopped transition retains its current owner and the exact cause.
/// Unlike a rejected input, the owner may already contain committed progress.
#[derive(Debug)]
#[must_use = "resume or close the retained owner and report its cause"]
pub struct Stopped<S, E> {
    pub state: S,
    pub cause: E,
}

impl<S, E> Stopped<S, E> {
    pub fn attach<R>(state: S, result: Result<R, E>) -> Result<(S, R), Self> {
        let cause = match result {
            Ok(value) => return Ok((state, value)),
            Err(cause) => cause,
        };
        Err(Self { state, cause })
    }

    pub fn map<T>(self, map: impl FnOnce(S) -> T) -> Stopped<T, E> {
        Stopped {
            state: map(self.state),
            cause: self.cause,
        }
    }

    pub fn active<I>(self) -> Stopped<State<I, S>, E> {
        self.map(State::Active)
    }

    pub fn convert<F: From<E>>(self) -> Stopped<S, F> {
        Stopped {
            state: self.state,
            cause: F::from(self.cause),
        }
    }
}
