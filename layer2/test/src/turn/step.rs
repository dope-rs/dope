use std::{mem, task::Poll};

use dope_core::executor::root;

#[derive(Debug, Default)]
pub struct Step {
    yielded: bool,
}

impl Step {
    pub const fn new() -> Self {
        Self { yielded: false }
    }
}

impl<'d> root::Root<'d> for Step {
    const ADMITTED: bool = true;
    type Output = ();
    fn poll(call: root::Context<'_, 'd, Self>) -> Poll<()> {
        let (mut this, context, _, _) = call.into_parts();
        if mem::replace(&mut this.yielded, true) {
            return Poll::Ready(());
        }
        context.wake();
        Poll::Pending
    }
}
