use std::{ops::ControlFlow, time};

use dope_core::{
    driver,
    driver::{result::poll, schedule, schedule::clock},
};
use drive::turn;
use turn::{modes, scope::Core};

use crate::executor::{self, drive, drive::clock::Time};

#[must_use]
pub(crate) struct Idle<'turn, 'd, M> {
    pub(in crate::executor) core: Core<'turn, 'd, M>,
}

impl<'turn, 'd, M> Idle<'turn, 'd, M>
where
    M: modes::Mode<'d>,
{
    pub(super) const fn new(core: Core<'turn, 'd, M>) -> Self {
        Self { core }
    }

    pub(crate) fn sync(mut self) -> Result<poll::Commit, poll::Error> {
        let work = self.core.turn.reactor();
        driver::Context::commit(&mut self.core.driver, work)
    }

    pub(crate) fn wait_for(
        &mut self,
        span: Option<time::Duration>,
        source: impl Time,
    ) -> Result<(), poll::Error> {
        let span = source.limit(span);
        driver::Context::wait(&mut self.core.driver, self.core.turn.reactor(), span)
    }

    pub(crate) fn is_quiet(&self) -> bool {
        self.core.is_quiet()
    }

    pub(crate) fn now(&self) -> clock::Moment<'d> {
        self.core.driver.driver_ref().clock().now()
    }
}

impl<'app, 'd: 'app, D, S> Idle<'_, 'd, modes::App<'_, 'app, 'd, D, S>>
where
    D: executor::raw::App<'d>,
{
    pub(crate) fn wait(mut self, source: impl Time) -> Result<(), poll::Error> {
        let span = if self.is_quiet() {
            let mut waits = schedule::Waits::new();
            if self.core.progress::<false>(Some(&mut waits)).is_break() {
                Some(time::Duration::ZERO)
            } else {
                match waits.as_ref() {
                    Some(schedule::Wait::Until(due)) => Some(source.timeout(*due)),
                    _ => None,
                }
            }
        } else {
            Some(time::Duration::ZERO)
        };
        self.wait_for(span, source)
    }

    pub(crate) fn is_fixed(&self) -> bool {
        if !self.is_quiet() {
            return false;
        }
        let mut waits = schedule::Waits::new();
        self.core.progress::<false>(Some(&mut waits)).is_continue()
            && match waits.as_ref() {
                Some(schedule::Wait::Until(due)) => *due > self.now(),
                _ => true,
            }
            && !self.core.driver.driver_ref().has_deferred()
    }

    pub(crate) fn drain(&self, state: Option<&mut schedule::Waits<'d>>) -> ControlFlow<()>
    where
        D: executor::raw::Drain<'d>,
    {
        self.core
            .mode
            .view
            .draining(self.core.mode.token, &self.core.driver.regions().0, state)
    }
}
