use std::{cell::Cell, task};

use dope_core::executor::root;

pub struct Dropped<'a>(pub &'a Cell<bool>, pub task::Poll<bool>);

impl Drop for Dropped<'_> {
    fn drop(&mut self) {
        assert!(!self.0.replace(true));
    }
}

impl<'d> root::Root<'d> for Dropped<'_> {
    type Output = bool;

    fn poll(ctx: root::Context<'_, 'd, Self>) -> task::Poll<Self::Output> {
        let (root, _, _, _) = ctx.into_parts();
        assert!(!root.0.get(), "root is alive whenever polled");
        root.1
    }
}

pub struct Outcome<'a> {
    pub output: task::Poll<Result<(), u8>>,
    pub polls: &'a Cell<Option<usize>>,
    pub dropped: &'a Cell<bool>,
    pub begun: &'a Cell<bool>,
}

impl Drop for Outcome<'_> {
    fn drop(&mut self) {
        self.dropped.set(!self.begun.get());
    }
}

impl<'d> root::Root<'d> for Outcome<'_> {
    type Output = Result<(), u8>;

    fn poll(ctx: root::Context<'_, 'd, Self>) -> task::Poll<Self::Output> {
        let (root, _, _, _) = ctx.into_parts();
        let this = root.as_ref().get_ref();
        this.polls
            .set(this.polls.get().and_then(|polls| polls.checked_add(1)));
        this.output
    }
}
