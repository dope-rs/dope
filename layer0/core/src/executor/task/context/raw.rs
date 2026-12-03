use core::{pin::Pin, task::Poll};

use crate::executor::task::{
    Fiber, Stream,
    context::{Admission, Context, Continue, PollCall},
};

/// Polls the original child with the supplied admission.
/// # Safety
/// The caller owns this unfinished pinned fiber and ends polling on Ready.
/// Drop the original fiber before exposing or consuming its output.
/// Delegation may return only to the enclosing owner that performs this drop.
pub unsafe fn poll<'call, 'turn, 'd: 'turn, F: Fiber<'d>>(
    fiber: Pin<&mut F>,
    admit: Admission<'call, 'turn, 'd>,
) -> (Poll<F::Output>, &'call mut Context<'turn, 'd>) {
    let context = admit.into_context();
    let result = F::poll(PollCall {
        fiber,
        context: &mut *context,
    });
    (result, context)
}

/// Polls the original stream with the supplied admission.
/// # Safety
/// The caller retains this pinned stream until EOF, then ends polling and drops it.
pub unsafe fn poll_next<'turn, 'd: 'turn, S: Stream<'d>>(
    stream: Pin<&mut S>,
    admit: Admission<'_, 'turn, 'd>,
) -> Poll<Option<S::Item>> {
    S::poll_next(PollCall {
        fiber: stream,
        context: admit.into_context(),
    })
}

/// Polls the original child after taking one application credit.
/// # Safety
/// The caller retains the unfinished final Pin and drops it on Ready before output use.
/// Delegation may return only to the enclosing owner that performs this drop.
pub unsafe fn poll_budgeted<'turn, 'd: 'turn, F: Fiber<'d>>(
    fiber: Pin<&mut F>,
    context: &mut Context<'turn, 'd>,
) -> Poll<F::Output> {
    let Continue::Permit(_permit) = context.try_continue() else {
        return Poll::Pending;
    };
    F::poll(PollCall { fiber, context })
}
