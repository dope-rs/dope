pub mod future;
mod join;
pub mod machine;
mod map;
mod pending;
mod pollfn;
pub mod race;
mod ready;
mod task;

use core::{pin, task::Poll};

pub use join::Join;
pub use map::Map;
pub use pending::Pending;
pub use pollfn::{PollFn, poll_fn};
pub use ready::Ready;
pub use task::Task;

use crate::context;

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
/// Ready ends that owner's polling authority; implementations do not duplicate it.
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
        let (this, admit) = call.into_admit();
        admit.poll(this.get_mut().as_mut()).0
    }
}
