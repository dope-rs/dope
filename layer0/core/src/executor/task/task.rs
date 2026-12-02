use core::{pin::Pin, task::Poll};

use crate::executor::task::{
    Fiber, Stream,
    context::{self, Continue, PollCall, PollResult},
};

/// One final pinned place that drops its child before releasing the output.
#[pin_project::pin_project]
#[repr(transparent)]
#[must_use = "a task does nothing unless it is driven"]
pub struct Task<F> {
    #[pin]
    state: Option<F>,
}

impl<F> Task<F> {
    pub const fn new(fiber: F) -> Self {
        Self { state: Some(fiber) }
    }

    pub(crate) fn try_poll<'d>(
        self: Pin<&mut Self>,
        context: &mut context::Context<'_, 'd>,
    ) -> PollResult<F::Output>
    where
        F: Fiber<'d>,
    {
        let mut state = self.project().state;
        let Some(fiber) = state.as_mut().as_pin_mut() else {
            return PollResult::Polled(Poll::Pending);
        };
        let Continue::Permit(_permit) = context.try_continue() else {
            return PollResult::Exhausted;
        };
        let result = F::poll(PollCall { fiber, context });
        if result.is_ready() {
            state.set(None);
        }
        PollResult::Polled(result)
    }

    pub(crate) fn poll_admitted<'d>(
        self: Pin<&mut Self>,
        context: &mut context::Context<'_, 'd>,
    ) -> Poll<F::Output>
    where
        F: Fiber<'d>,
    {
        let mut state = self.project().state;
        let Some(fiber) = state.as_mut().as_pin_mut() else {
            return Poll::Pending;
        };
        let result = F::poll(PollCall { fiber, context });
        if result.is_ready() {
            state.set(None);
        }
        result
    }

    pub(crate) fn poll_next_admitted<'d>(
        self: Pin<&mut Self>,
        context: &mut context::Context<'_, 'd>,
    ) -> Poll<Option<F::Item>>
    where
        F: Stream<'d>,
    {
        let mut state = self.project().state;
        let Some(fiber) = state.as_mut().as_pin_mut() else {
            return Poll::Ready(None);
        };
        let result = F::poll_next(PollCall { fiber, context });
        if matches!(result, Poll::Ready(None)) {
            state.set(None);
        }
        result
    }
}
