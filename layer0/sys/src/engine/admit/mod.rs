mod context;
mod guard;
pub mod raw;

pub use context::Context;
pub use guard::Guard;

use std::fmt::Debug;

use crate::io::{reactor::Full, request};

pub type Cancellation<C> = Result<
    Cancelled,
    Error<
        <<C as Context>::Native as Native>::Error<(
            <C as Context>::Key,
            Cause<<C as Context>::Failure>,
        )>,
    >,
>;

/// Reserves native capacity without consuming the host's operation ownership.
pub trait Admit<C: Context>: Sized {
    type Admission<'a>: Guard<C> + raw::Retain<C>
    where
        Self: 'a;

    fn try_admit(&mut self) -> Result<Self::Admission<'_>, Full>;
}

pub trait Backend<C: Context>: Sized {
    fn try_cancel<const FAMILY: u8>(
        &mut self,
        key: C::Key,
        pending: bool,
        slot: Option<&<C::Inputs as request::Context>::Target>,
    ) -> Cancellation<C>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cancelled {
    Submitted,
    Queued,
    Completed,
}

/// The native queue does not own the requested completion.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Absent;

/// Host-independent native admission and cancellation domains.
pub trait Native {
    type Selection: Copy + Eq + Debug;
    type Permit;
    type Error<F>;
}

/// Native preparation failed without changing the requested operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cause<F> {
    Absent(Absent),
    Reactor(F),
}

/// Queue exhaustion and rejected native state have distinct recovery paths.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error<E> {
    Full(Full),
    Rejected(E),
}
