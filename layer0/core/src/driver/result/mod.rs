pub mod poll;

use dope_sys::{
    engine::{admit::Error, register},
    io::reactor::Full,
};
use o3::{alloc, depot::arena::slab::Vacancy};

use crate::driver::settings::errors;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct SubmitError(SubmitCause);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SubmitCause<F = crate::Reject> {
    /// Queue or flight capacity can become available after existing work retires.
    Full,
    /// Every identity in the retained flight group has been permanently consumed.
    IdentityExhausted,
    Reactor(F),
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

impl From<Error<crate::Reject>> for SubmitError {
    fn from(error: Error<crate::Reject>) -> Self {
        Self(error.into())
    }
}

impl<F> From<Error<F>> for SubmitCause<F> {
    fn from(error: Error<F>) -> Self {
        match error {
            Error::Full(_) => Self::Full,
            Error::Rejected(cause) => Self::Reactor(cause),
        }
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
            Vacancy::NoIdentity => SubmitCause::IdentityExhausted,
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
    Register(register::Error<crate::Reject>),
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
