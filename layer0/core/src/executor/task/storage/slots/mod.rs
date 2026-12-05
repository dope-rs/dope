use crate::{
    driver::schedule::ready::task,
    executor::task::{
        Fiber,
        context::{self, wake},
    },
};
use core::{pin::Pin, task::Poll};

pub(crate) mod raw;

pub(in crate::executor::task) fn poll<'d, F: Fiber<'d>>(
    fiber: Pin<&mut F>,
    context: &mut context::Context<'_, 'd>,
    binding: impl task::raw::Binding<'d>,
) -> Poll<(F::Output, task::Reclaim)> {
    let poll = {
        let mut child = context.child(wake::Waker::from_parent(binding.waker()));
        F::poll(context::PollCall {
            fiber,
            context: &mut child,
        })
    };
    let Poll::Ready(output) = poll else {
        return Poll::Pending;
    };
    Poll::Ready((output, binding.reclaim()))
}
