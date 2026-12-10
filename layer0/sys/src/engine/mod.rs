use std::{ops::ControlFlow, task};

use o3::{alloc, buffer, mem::slot::Occupied};

use crate::{
    io::reactor::event::{self, fault},
    memory,
    table::token::host,
};

pub mod admit;
mod cancel;
mod install;
pub mod raw;
pub mod register;
pub mod ring;
pub mod shutdown;
pub use cancel::Cancel;
pub use install::Install;

/// Exact completed receive ownership and its original projection context.
pub trait Buffer {
    type Layout: memory::raw::Layout;
    type Token;
    type Context: memory::Context<Layout = Self::Layout> + buffer::raw::Fixed<Self::Token>;
    type Retained;
    type Arena<C>;
    type Root<'d, C>: Copy
    where
        C: 'd,
        Self::Retained: 'd;
}

/// Selects the native backend owner for its host's typed contracts.
pub trait Source<C> {
    type Backend: shutdown::Shutdown;
}

/// Selects retained construction and fixed-file removal owners.
pub trait Storage<C, L>: Removal {
    type Primary: Copy;
    type Removed: Copy;
    type Cleanup: memory::Cleanup<Self::Primary>;
    type Release: memory::Cleanup<(Self::Removed, Self::Slot)>;
}

pub enum Rejected<F, C, R> {
    Refused(F),
    Cleanup(C),
    Release(R),
}

impl<'p, F, P: Into<F>, C, R> From<Result<P, Occupied<'p, C>>>
    for Rejected<F, Occupied<'p, C>, Occupied<'p, R>>
{
    fn from(result: Result<P, Occupied<'p, C>>) -> Self {
        match result {
            Ok(cause) => Self::Refused(cause.into()),
            Err(state) => Self::Cleanup(state),
        }
    }
}

impl<F: From<alloc::Error>, C, R> From<alloc::Error> for Rejected<F, C, R> {
    fn from(cause: alloc::Error) -> Self {
        Self::Refused(cause.into())
    }
}

/// Selects the native fixed-file target retained by a failed removal.
pub trait Removal {
    type Slot: Copy + Eq;
}

/// Driver-local work that must be drained before blocking.
pub trait Pending {
    fn has_deferred(&self) -> bool;
}

/// Runs the active application's phase after each native loan has ended.
pub trait Mode<'d, Q = (), O = ()>: Sized {
    type Flight: host::Flight;
    type Held;
    type Work: Copy;
    type Pending<'p>
    where
        'd: 'p;

    fn replay<'p>(
        &mut self,
        work: Self::Work,
        pending: &mut Self::Pending<'p>,
    ) -> ControlFlow<Self::Held>
    where
        'd: 'p;

    fn emit<'p>(
        &mut self,
        event: event::raw::Delivery<'_, 'd, Self::Flight>,
        work: Self::Work,
        pending: &mut Self::Pending<'p>,
    ) -> ControlFlow<Self::Held>
    where
        'd: 'p;

    fn park(&mut self);
    fn observed(observer: &O) -> ControlFlow<()>;
}

/// Exact failure from native dispatch or completion decoding.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Failure<P, F> {
    Native(P),
    Completion(fault::Dispatch<F>),
}

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
#[must_use = "pending backend events must be drained before blocking"]
pub enum Drain {
    /// The visible event queue was empty after synchronization.
    Drained,
    /// Visible events require another reactor turn.
    Pending,
}

impl From<task::Poll<()>> for Drain {
    fn from(state: task::Poll<()>) -> Self {
        match state {
            task::Poll::Ready(()) => Self::Drained,
            task::Poll::Pending => Self::Pending,
        }
    }
}
