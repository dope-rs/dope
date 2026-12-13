use std::{ops::ControlFlow, pin};

use dope_sys::io::reactor::event;
use o3::base::cell::region;

use crate::{
    control,
    driver::{life, schedule},
    executor,
};

/// Keep admitted owner identities, presence, addresses and routes fixed through finish.
/// Neither method replaces owners or reclaims storage before native shutdown and drain.
pub trait Drain<'d>: executor::raw::App<'d> {
    fn begin(
        this: control::Installed<'_, 'd, Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl event::Report<Event = crate::Reported>>,
    );

    /// Reports drain work after the application's pre-park traversal.
    /// Completion does not authorize reclaiming retained native owners.
    fn progress(
        self: pin::Pin<&Self>,
        region: &region::Token<region::Identity<'d>>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()>;

    fn force(
        this: control::Installed<'_, 'd, Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl event::Report<Event = crate::Reported>>,
    );
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Outcome {
    Quiesced,
    Forced,
}

#[must_use]
pub struct Report<Q> {
    request: executor::Requested<Q>,
    outcome: Outcome,
}

impl<Q> Report<Q> {
    pub(crate) const fn new(request: executor::Requested<Q>, outcome: Outcome) -> Self {
        Self { request, outcome }
    }

    pub const fn outcome(&self) -> Outcome {
        self.outcome
    }

    pub fn into_parts(self) -> (executor::Requested<Q>, Outcome) {
        (self.request, self.outcome)
    }
}
