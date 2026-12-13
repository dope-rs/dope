use crate::{
    driver::schedule::ready::node,
    task::{
        Fiber,
        context::{self, wake},
    },
};
use core::{mem, pin::Pin, task::Poll};
use o3::depot::array::{Phase, Selection, Staged};

pub(in crate::task) fn select<'a, 'd, F: Fiber<'d>>(
    entry: Pin<&'a mut Phase<F, F::Output>>,
    context: &mut context::Context<'_, 'd>,
    first: &mut bool,
) -> Option<Staged<'a, F, F::Output>> {
    let mut live = match entry.select() {
        Selection::Vacant => return None,
        Selection::Staged(done) => return Some(done),
        Selection::Live(live) => live,
    };
    if !mem::replace(first, false) {
        let context::Continue::Permit(_permit) = context.try_continue() else {
            return None;
        };
    }
    match F::poll(context::PollCall {
        fiber: live.pin(),
        context,
    }) {
        Poll::Pending => None,
        Poll::Ready(output) => Some(live.complete(output)),
    }
}

pub(in crate::task) fn poll<'d, F: Fiber<'d>>(
    fiber: Pin<&mut F>,
    context: &mut context::Context<'_, 'd>,
    parent: node::Parent<'d>,
) -> Poll<F::Output> {
    let mut child = context.child(wake::Waker::from_parent(parent));
    F::poll(context::PollCall {
        fiber,
        context: &mut child,
    })
}
