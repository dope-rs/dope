use std::task::Poll;

use dope_core::executor::task::{
    Fiber,
    context::{PollCall, raw},
};

pub(in crate::fibers) struct Once<F> {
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
        // SAFETY: the private child stays pinned until this poll drops it.
        let mut slot = unsafe { this.map_unchecked_mut(|this| &mut this.fiber) };
        let Some(fiber) = slot.as_mut().as_pin_mut() else {
            return Poll::Pending;
        };
        // SAFETY: this call transfers admission once and drops the child below.
        let (result, _) = unsafe { raw::poll(fiber, admit) };
        slot.set(None);
        Poll::Ready(match result {
            Poll::Ready(output) => Some(output),
            Poll::Pending => None,
        })
    }
}
