use std::{pin, task::Poll};

use crate::{
    driver::{
        self,
        schedule::{app, clock::Moment, ready},
    },
    executor::drive::{self, clock},
};

/// Runtime poll capability tying one exact root and driver to a poll.
pub struct Context<'poll, 'd: 'poll, R> {
    root: pin::Pin<&'poll mut R>,
    wake: ready::Target<'d>,
    work: app::Work<'poll, 'd>,
    driver: &'poll mut driver::Local<'d>,
}

/// Remaining application-lane credits for one root poll.
#[derive(Clone, Copy)]
pub struct Budget<'poll, 'd> {
    wake: ready::Target<'d>,
    work: app::Work<'poll, 'd>,
}

const _: () = {
    assert!(size_of::<Budget<'static, 'static>>() == 3 * size_of::<usize>());
    assert!(align_of::<Budget<'static, 'static>>() == align_of::<usize>());
};

impl<'poll, 'd, R> Context<'poll, 'd, R> {
    pub(crate) fn new(
        root: pin::Pin<&'poll mut R>,
        wake: ready::Target<'d>,
        work: app::Work<'poll, 'd>,
        driver: &'poll mut driver::Local<'d>,
    ) -> Self {
        Self {
            root,
            wake,
            work,
            driver,
        }
    }

    pub fn into_parts(
        self,
    ) -> (
        pin::Pin<&'poll mut R>,
        ready::Target<'d>,
        app::Work<'poll, 'd>,
        &'poll mut driver::Local<'d>,
    ) {
        (self.root, self.wake, self.work, self.driver)
    }
}

impl<'poll, 'd> Budget<'poll, 'd> {
    pub(crate) const fn new(wake: ready::Target<'d>, work: app::Work<'poll, 'd>) -> Self {
        Self { wake, work }
    }

    pub fn target(self) -> ready::Target<'d> {
        self.wake
    }

    pub fn now(self) -> Moment<'d> {
        self.work.clock().now()
    }

    /// Reserves one more application transition, requeueing the root when its
    /// current application-lane share is exhausted.
    pub fn try_continue(self) -> Option<app::Permit<'poll, 'd>> {
        let permit = self.work.permit();
        if permit.is_none() {
            self.wake.wake();
        }
        permit
    }
}

/// Transient pinned control-flow root.
/// Driver authority retains the application through terminal quiescence.
pub trait Root<'d>: Sized {
    const ADMITTED: bool = false;
    type Output;
    fn poll(context: Context<'_, 'd, Self>) -> Poll<Self::Output>;
}

mod sealed;
pub(in crate::executor::root) use sealed::Sealed;

/// Invariant identity issued by one live driver generation.
pub struct Origin<'d>(pub(super) driver::Invariant<'d>);

pub trait Runner<'d>: Sealed {
    fn identity(&self) -> Origin<'d>;

    fn run_turns<C: clock::Input<'d>, R: Root<'d>>(
        &mut self,
        source: C,
        root: R,
    ) -> Result<R::Output, drive::Error>;
}
