pub mod batch;
pub mod group;
pub mod storage;
pub mod time;
pub mod wait;

pub mod future;
mod join;
mod pollfn;
pub mod race;
mod ready;
mod task;

use core::{pin, task::Poll};

pub use join::Join;
pub use pollfn::{PollFn, poll_fn};
pub use ready::Ready;
pub use task::Task;

pub mod context;
pub use context::wake;
pub use context::{Admission, Context, Continue, PollCall, PollResult};

#[derive(Clone, Copy, Debug)]
enum Side {
    Left,
    Right,
}

impl Side {
    const fn other(self) -> Self {
        match self {
            Self::Left => Self::Right,
            Self::Right => Self::Left,
        }
    }
}

#[must_use = "a fiber does nothing unless it is driven"]
/// A pinned unit of cooperative work admitted by its live owner and driver.
/// Ready ends polling; the owning task drops this fiber before exposing its output.
/// [`Task`] retains standalone completion; nested polls share admission and budget.
pub trait Fiber<'d>: Sized {
    type Output;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output>;
}

/// A pinned sequence whose owner stops polling after `Ready(None)`.
/// Each admitted call may yield one item while retaining the same stream owner.
/// `PollCall` admits work; it does not track stream completion.
/// [`Task`] releases the child at end and retains that terminal result.
#[must_use = "a stream does nothing unless it is driven"]
pub trait Stream<'d>: Sized {
    type Item;

    fn poll_next(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Option<Self::Item>>;
}

impl<'d, F: Fiber<'d>> Fiber<'d> for pin::Pin<&mut Task<F>> {
    type Output = F::Output;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, context) = call.into_parts();
        this.get_mut().as_mut().poll_admitted(context)
    }
}

impl<'d> Fiber<'d> for std::convert::Infallible {
    type Output = Self;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        match *call.into_fiber().get_mut() {}
    }
}

impl<'d, F: Fiber<'d>> crate::executor::root::Root<'d> for F {
    type Output = F::Output;
    const ADMITTED: bool = true;

    fn poll(call: crate::executor::root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (fiber, target, work, driver) = call.into_parts();
        let mut context = Context::new(target, work, driver);
        F::poll(PollCall {
            fiber,
            context: &mut context,
        })
    }
}

impl<'d> Fiber<'d> for &mut crate::signal::Wait<'_, 'd> {
    type Output = Result<(), crate::signal::Error>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, context) = call.into_parts();
        this.get_mut().poll(context.completion())
    }
}
