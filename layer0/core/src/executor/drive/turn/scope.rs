use std::{mem, ops::ControlFlow, time};

use crate::{
    driver::{
        self, life,
        result::poll,
        schedule::{self, clock, state},
    },
    executor::{
        self,
        drive::{self, clock::Time, turn::modes},
    },
    io::Event,
};
use o3::base::cell::brand;
use state::scope;

pub(crate) struct Scope<'run, 'app, 'd: 'app, D: executor::raw::Layout<'d>, S, Report> {
    driver: &'run mut life::Lifecycle<'d, Report>,
    view: executor::raw::View<'app, 'd, D, S, D::ParkPlan>,
    token: &'run mut brand::Token<brand::Identity<'d>>,
    schedule: scope::Scope<'run, 'd>,
    pending: &'run mut Option<Event<'d>>,
}

pub(crate) struct Boot<'run, 'd, Report> {
    driver: &'run mut life::Lifecycle<'d, Report>,
    schedule: scope::Scope<'run, 'd>,
}

pub(crate) struct Core<'turn, 'd, M, Report> {
    pub(crate) driver: &'turn mut life::Lifecycle<'d, Report>,
    pub(crate) turn: scope::Guard<'turn, 'd>,
    pub(crate) mode: M,
}

impl<'run, 'app, 'd: 'app, D, S, Report: crate::io::Report> Scope<'run, 'app, 'd, D, S, Report>
where
    D: executor::raw::App<'d>,
{
    pub(crate) fn new(
        scope: &'run mut life::Scope<'_, 'd, Report>,
        view: executor::raw::View<'app, 'd, D, S, D::ParkPlan>,
        pending: &'run mut Option<Event<'d>>,
    ) -> Self {
        let (token, driver, schedule) = scope.split();
        Self {
            driver,
            view,
            token,
            schedule,
            pending,
        }
    }

    pub(crate) fn begin(
        &mut self,
        tick: clock::Sample,
    ) -> (
        Core<'_, 'd, modes::App<'_, 'app, 'd, D, S>, Report>,
        &mut Option<Event<'d>>,
    ) {
        let turn = self.schedule.begin_at(tick);
        let park = if D::PARK {
            turn.turn().app().lease()
        } else {
            None
        };
        let mode = modes::App {
            view: self.view,
            token: &mut *self.token,
            park,
        };
        let core = Core {
            driver: &mut *self.driver,
            turn,
            mode,
        };
        (core, self.pending)
    }

    pub(crate) fn driver_ref(&self) -> driver::Reference<'d> {
        self.driver.driver_ref()
    }
}

impl<'run, 'd, Report: crate::io::Report> Boot<'run, 'd, Report> {
    pub(crate) fn try_new<Q>(
        core: &'run mut executor::session::Core<'_, 'd, Q, Report>,
    ) -> Result<Self, life::Busy> {
        if core.pending.is_some() {
            return Err(life::Busy);
        }
        core.scope.try_boot()?;
        let (_, driver, schedule) = core.scope.split();
        Ok(Self { driver, schedule })
    }

    pub(crate) fn driver_ref(&self) -> driver::Reference<'d> {
        self.driver.driver_ref()
    }

    pub(crate) fn begin(&mut self, tick: clock::Sample) -> Core<'_, 'd, modes::Boot, Report> {
        Core {
            driver: &mut *self.driver,
            turn: self.schedule.begin_at(tick),
            mode: modes::Boot,
        }
    }
}

impl<'d, M: modes::Mode<'d>, Report: crate::io::Report> Core<'_, 'd, M, Report> {
    pub(crate) fn park(
        &mut self,
        events: ControlFlow<M::Held, poll::Drain>,
        status: ControlFlow<()>,
    ) -> Result<ControlFlow<(), bool>, poll::Error> {
        M::park(self);
        if status.is_break() {
            return Ok(ControlFlow::Break(()));
        }
        Ok(ControlFlow::Continue(self.idle(events)?))
    }

    pub(crate) fn quiesce(
        &mut self,
        events: ControlFlow<M::Held, poll::Drain>,
    ) -> Result<bool, poll::Error> {
        M::park(self);
        self.idle(events)
    }

    fn idle(&mut self, events: ControlFlow<M::Held, poll::Drain>) -> Result<bool, poll::Error> {
        match events {
            ControlFlow::Break(_) => Ok(false),
            ControlFlow::Continue(poll::Drain::Pending) => {
                // Submitted work still needs a native completion pass before idling.
                let _commit = self.sync()?;
                Ok(false)
            }
            ControlFlow::Continue(poll::Drain::Drained) => Ok(true),
        }
    }

    pub(crate) fn sync(&mut self) -> Result<poll::Commit, poll::Error> {
        life::Lifecycle::commit(self.driver, self.turn.reactor())
    }

    pub(crate) fn wait_for(
        &mut self,
        span: Option<time::Duration>,
        source: impl Time,
    ) -> Result<(), poll::Error> {
        life::Lifecycle::wait(self.driver, self.turn.reactor(), source.limit(span))
    }

    pub(crate) fn quiet(&self) -> bool {
        !self.turn.is_exhausted() && !self.driver.driver_ref().ready().has_ready()
    }

    pub(crate) fn is_quiet(&self, events: &ControlFlow<M::Held, poll::Drain>) -> bool {
        matches!(events, ControlFlow::Continue(poll::Drain::Drained)) && self.quiet()
    }
}

impl<'app, 'd: 'app, D, S, Report: crate::io::Report>
    Core<'_, 'd, modes::App<'_, 'app, 'd, D, S>, Report>
where
    D: executor::raw::App<'d>,
{
    pub(crate) fn progress<const STOP: bool>(
        &self,
        mut waits: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let driver = self.driver.driver_ref();
        let view = executor::raw::Progress::new(&self.driver.local.region, driver.clock());
        let app = self.mode.view.app(self.mode.token);
        D::progress::<STOP>(app, view, waits.as_deref_mut())?;
        if STOP && driver.has_deferred() {
            return ControlFlow::Break(());
        }
        if let Some(waits) = waits
            && (!STOP || waits.as_ref().is_some())
            && let Some(due) = driver.timer().earliest()
        {
            waits.until(due);
        }
        ControlFlow::Continue(())
    }

    pub(crate) fn wait(&mut self, source: impl Time) -> Result<(), poll::Error> {
        let span = if self.quiet() {
            let mut waits = schedule::Waits::new();
            if self.progress::<false>(Some(&mut waits)).is_break() {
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

    pub(crate) fn complete<C: Time>(
        &mut self,
        source: C,
        events: ControlFlow<(), poll::Drain>,
        status: ControlFlow<()>,
    ) -> Result<ControlFlow<(), Option<C::Proof<'d>>>, drive::Error> {
        match self.park(events, status)? {
            ControlFlow::Break(()) => return Ok(ControlFlow::Break(())),
            ControlFlow::Continue(false) => return Ok(ControlFlow::Continue(None)),
            ControlFlow::Continue(true) => {}
        }
        let fixed = !C::FIXED || self.is_fixed();
        let proof = source.proof(self.driver.driver_ref());
        let commit = self.sync()?;
        Ok(ControlFlow::Continue(
            (fixed && matches!(commit, poll::Commit::Drained)).then_some(proof),
        ))
    }

    pub(crate) fn is_fixed(&self) -> bool {
        if !self.quiet() {
            return false;
        }
        let mut waits = schedule::Waits::new();
        self.progress::<false>(Some(&mut waits)).is_continue()
            && match waits.as_ref() {
                Some(schedule::Wait::Until(due)) => *due > self.driver.driver_ref().clock().now(),
                _ => true,
            }
            && !self.driver.driver_ref().has_deferred()
    }

    pub(crate) fn shutdown(&self) -> bool {
        let mut waits = schedule::Waits::new();
        self.progress::<true>(Some(&mut waits)).is_continue() && waits.as_ref().is_none()
    }

    pub(crate) fn begin_drain(&mut self)
    where
        D: executor::raw::Drain<'d>,
    {
        self.mode
            .view
            .begin_drain(self.mode.token, self.turn.turn(), &mut *self.driver);
    }

    pub(crate) fn force_drain(&mut self)
    where
        D: executor::raw::Drain<'d>,
    {
        self.mode
            .view
            .force_drain(self.mode.token, self.turn.turn(), &mut *self.driver);
    }

    pub(crate) fn drain(&self, state: Option<&mut schedule::Waits<'d>>) -> ControlFlow<()>
    where
        D: executor::raw::Drain<'d>,
    {
        self.mode
            .view
            .draining(self.mode.token, &(&self.driver.local.region).0, state)
    }
}

const _: () = {
    assert!(mem::size_of::<Boot<'_, '_, ()>>() == 2 * mem::size_of::<usize>());
    assert!(mem::align_of::<Boot<'_, '_, ()>>() == mem::align_of::<usize>());
};
