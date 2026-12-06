use std::task::Poll;

use crate::fibers::sealed;

use dope_core::executor::task::{Fiber, context::PollCall};

#[pin_project::pin_project]
pub(in crate::fibers) struct Once<F> {
    #[pin]
    fiber: Option<F>,
}

impl<F> Once<F> {
    pub(in crate::fibers) fn new(fiber: F) -> Self {
        Self { fiber: Some(fiber) }
    }
}

impl<'d, F: Fiber<'d>> Fiber<'d> for Once<F> {
    type Output = Option<F::Output>;
    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, admit) = call.into_admit();
        sealed::poll(this.project().fiber, admit)
    }
}
