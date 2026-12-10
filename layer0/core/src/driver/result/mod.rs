pub mod poll;

use dope_sys::{engine::register, io::reactor::Full};
use o3::{alloc, depot::arena::slab::Vacancy};

use crate::driver::settings::errors;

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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct SubmitError(SubmitCause);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SubmitCause {
    /// Queue or flight capacity can become available after existing work retires.
    Full,
    /// Every identity in the retained flight group has been permanently consumed.
    IdentityExhausted,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OwnedAccept {
    Unsupported,
    Submit(SubmitError),
}

impl SubmitError {
    pub fn cause(self) -> SubmitCause {
        self.0
    }
}

impl From<Full> for SubmitError {
    fn from(_: Full) -> Self {
        Self(SubmitCause::Full)
    }
}

impl From<Vacancy> for SubmitError {
    fn from(error: Vacancy) -> Self {
        Self(match error {
            Vacancy::Full => SubmitCause::Full,
            Vacancy::IdentityExhausted => SubmitCause::IdentityExhausted,
        })
    }
}

/// Construction failures without an outstanding native retirement.
#[derive(Clone, Debug)]
pub enum Refused {
    Plan(errors::Config),
    Allocation(alloc::Error),
    Entropy(crate::Errno),
    Native(crate::Primary),
    Removal(crate::ReleasePrimary),
    Register(register::Error),
}

impl From<crate::Primary> for Refused {
    fn from(cause: crate::Primary) -> Self {
        Self::Native(cause)
    }
}

impl From<crate::ReleasePrimary> for Refused {
    fn from(cause: crate::ReleasePrimary) -> Self {
        Self::Removal(cause)
    }
}

impl From<alloc::Error> for Refused {
    fn from(cause: alloc::Error) -> Self {
        Self::Allocation(cause)
    }
}

impl From<alloc::Overflow> for Refused {
    fn from(cause: alloc::Overflow) -> Self {
        Self::Allocation(cause.into())
    }
}

impl From<alloc::Exhausted> for Refused {
    fn from(cause: alloc::Exhausted) -> Self {
        Self::Allocation(cause.into())
    }
}
