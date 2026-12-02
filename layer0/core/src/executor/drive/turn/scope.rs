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
        raw::Plan as _,
    },
};
use state::scope;

pub(crate) struct Boot<'run, 'd, Report> {
    driver: &'run mut life::Lifecycle<'d, Report>,
    schedule: &'run mut state::Core<'d>,
}

pub struct Core<'turn, 'd, M, Report> {
    pub(crate) driver: &'turn mut life::Lifecycle<'d, Report>,
    pub(crate) turn: scope::Guard<'turn, 'd>,
    pub(crate) mode: M,
}

impl<'run, 'd, Report: crate::io::Report> Boot<'run, 'd, Report> {
    pub(crate) fn try_new<Q>(
        core: &'run mut life::Core<'_, 'd, Q, Report>,
    ) -> Result<Self, life::Busy> {
        if core.pending.is_some() {
            return Err(life::Busy);
        }
        core.try_boot()?;
        let (_, driver, schedule) = core.split();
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

impl<'d, M, Report: crate::io::Report> Core<'_, 'd, M, Report> {
    pub(crate) fn park(
        &mut self,
        events: ControlFlow<M::Held, poll::Drain>,
        status: ControlFlow<()>,
    ) -> Result<ControlFlow<(), bool>, poll::Error>
    where
        M: modes::Mode<'d>,
    {
        M::park(self);
        self.parked(events, status)
    }

    fn parked<H>(
        &mut self,
        events: ControlFlow<H, poll::Drain>,
        status: ControlFlow<()>,
    ) -> Result<ControlFlow<(), bool>, poll::Error> {
        if status.is_break() {
            return Ok(ControlFlow::Break(()));
        }
        Ok(ControlFlow::Continue(self.idle(events)?))
    }

    pub(crate) fn quiesce(
        &mut self,
        events: ControlFlow<M::Held, poll::Drain>,
    ) -> Result<bool, poll::Error>
    where
        M: modes::Mode<'d>,
    {
        M::park(self);
        self.idle(events)
    }

    fn idle<H>(&mut self, events: ControlFlow<H, poll::Drain>) -> Result<bool, poll::Error> {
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

    pub(crate) fn is_quiet<H>(&self, events: &ControlFlow<H, poll::Drain>) -> bool {
        matches!(events, ControlFlow::Continue(poll::Drain::Drained)) && self.quiet()
    }
}

impl<'scope, 'turn, 'app, 'd: 'app, D, S, Report: crate::io::Report>
    Core<'scope, 'd, modes::App<'turn, 'app, 'd, D, S>, Report>
where
    D: executor::raw::App<'d>,
{
    pub(crate) fn park_native(&mut self) {
        if D::PARK {
            let stored = self.mode.token.pin_mut(self.mode.stored).project();
            // SAFETY: this exact installed root retains its admitted plan.
            unsafe {
                stored
                    .park
                    .run::<D>(stored.app, self.turn.turn(), &mut *self.driver)
            };
        }
    }

    pub(crate) fn progress<const STOP: bool>(
        &self,
        mut waits: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let driver = self.driver.driver_ref();
        let view = executor::raw::Progress::new(&self.driver.local.region, driver.clock());
        let app = self
            .mode
            .token
            .borrow_pin(self.mode.stored)
            .project_ref()
            .app;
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

    fn wait_span(&self, source: impl Time) -> Option<time::Duration> {
        if self.quiet() {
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
        }
    }

    pub(crate) fn wait_native(&mut self, source: impl Time) -> Result<(), poll::Error> {
        let span = self.wait_span(source);
        self.wait_for(span, source)
    }

    pub(crate) fn complete<C: Time>(
        &mut self,
        events: ControlFlow<(), poll::Drain>,
        status: ControlFlow<()>,
    ) -> Result<ControlFlow<(), bool>, drive::Error>
    where
        modes::App<'turn, 'app, 'd, D, S>: modes::Mode<'d, Held = ()>,
    {
        modes::Mode::park(self);
        self.completed::<C>(events, status)
    }

    fn completed<C: Time>(
        &mut self,
        events: ControlFlow<(), poll::Drain>,
        status: ControlFlow<()>,
    ) -> Result<ControlFlow<(), bool>, drive::Error> {
        match self.parked(events, status)? {
            ControlFlow::Break(()) => return Ok(ControlFlow::Break(())),
            ControlFlow::Continue(false) => return Ok(ControlFlow::Continue(false)),
            ControlFlow::Continue(true) => {}
        }
        let fixed = !C::FIXED || self.is_fixed();
        let commit = self.sync()?;
        Ok(ControlFlow::Continue(
            fixed && matches!(commit, poll::Commit::Drained),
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
        D::begin(
            self.mode.token.pin_mut(self.mode.stored).project().app,
            self.turn.turn(),
            &mut *self.driver,
        );
    }

    pub(crate) fn force_drain(&mut self)
    where
        D: executor::raw::Drain<'d>,
    {
        D::force(
            self.mode.token.pin_mut(self.mode.stored).project().app,
            self.turn.turn(),
            &mut *self.driver,
        );
    }

    pub(crate) fn drain(&self, state: Option<&mut schedule::Waits<'d>>) -> ControlFlow<()>
    where
        D: executor::raw::Drain<'d>,
    {
        <D as executor::raw::Drain<'d>>::progress(
            self.mode
                .token
                .borrow_pin(self.mode.stored)
                .project_ref()
                .app,
            &self.driver.local.region.0,
            state,
        )
    }
}

impl<'turn, 'app, 'd: 'app, D, Report: crate::io::Report>
    Core<'turn, 'd, modes::App<'turn, 'app, 'd, D>, Report>
where
    D: executor::raw::App<'d>,
{
    pub(crate) fn prepare(
        self,
        events: ControlFlow<(), poll::Drain>,
        status: ControlFlow<()>,
    ) -> Core<
        'turn,
        'd,
        modes::App<'turn, 'app, 'd, D, (ControlFlow<(), poll::Drain>, ControlFlow<()>)>,
        Report,
    > {
        let Core {
            driver,
            mut turn,
            mode,
        } = self;
        let modes::App {
            stored,
            token,
            state,
        } = mode;
        turn.expire();
        drop(state);
        Core {
            driver,
            turn,
            mode: modes::App {
                stored,
                token,
                state: (events, status),
            },
        }
    }
}

impl<'turn, 'app, 'd: 'app, D, Report: crate::io::Report>
    Core<
        'turn,
        'd,
        modes::App<'turn, 'app, 'd, D, (ControlFlow<(), poll::Drain>, ControlFlow<()>)>,
        Report,
    >
where
    D: executor::raw::App<'d>,
{
    pub fn step(&mut self) -> Option<(D::View<'_>, crate::control::Step<'_, 'd>)>
    where
        D: crate::control::Control<'d>,
    {
        let step = self.turn.turn().next_step(self.driver.context())?;
        let owner = self.mode.token.pin_mut(self.mode.stored).project().app;
        // SAFETY: this is the exact installed pinned owner, borrowed only for this step.
        Some((unsafe { D::root(owner) }, step))
    }

    pub fn wait(
        mut self,
        source: drive::clock::Bound<drive::clock::Span>,
        timeout: time::Duration,
    ) -> Result<(), drive::Error> {
        self.wait_with(source, timeout)
    }

    pub fn wait_wall(mut self, timeout: time::Duration) -> Result<(), drive::Error> {
        self.wait_with(drive::clock::wall(), timeout)
    }

    fn wait_with(
        &mut self,
        source: impl Time,
        timeout: time::Duration,
    ) -> Result<(), drive::Error> {
        let (events, status) = self.mode.state;
        self.park_native();
        match self.parked(events, status)? {
            ControlFlow::Break(()) => Err(drive::Error::Shutdown),
            ControlFlow::Continue(idle) => {
                if idle {
                    let span = self.wait_span(source);
                    self.wait_for(Some(span.map_or(timeout, |span| span.min(timeout))), source)?;
                }
                Ok(())
            }
        }
    }

    pub fn finish(mut self) -> Result<bool, drive::Error> {
        let (events, status) = self.mode.state;
        self.park_native();
        match self.completed::<drive::clock::Wall>(events, status)? {
            ControlFlow::Break(()) => Err(drive::Error::Shutdown),
            ControlFlow::Continue(done) => Ok(done),
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Boot<'_, '_, ()>>() == 2 * mem::size_of::<usize>());
    assert!(mem::align_of::<Boot<'_, '_, ()>>() == mem::align_of::<usize>());
};
