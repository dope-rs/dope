use std::{mem, ops::ControlFlow, time};

use dope_sys::{engine, engine::Mode, engine::Pending as _, engine::register, io::reactor::event};

use crate::{
    Engine, Reported, control,
    driver::{
        self, life,
        result::poll,
        retained::flight,
        schedule::{self, clock, state},
    },
    executor::{
        self,
        drive::{
            self,
            clock::{Input, Time, Wall},
            turn::modes,
        },
    },
    io::fd::access::Access,
    topology::lending,
};

pub(crate) struct Boot<'run, 'd, Report> {
    driver: &'run mut life::Lifecycle<'d, Report>,
    schedule: &'run mut state::Core<'d>,
}

pub struct Core<'turn, 'd, M, Report> {
    pub(crate) driver: &'turn mut life::Lifecycle<'d, Report>,
    pub(crate) turn: state::Guard<'turn, 'd>,
    pub(crate) mode: M,
}

// SAFETY: Only the active Core phases implement Mode and own this paired turn.
unsafe impl<'scope, 'd, M, R> engine::raw::Owner<'d, Engine, flight::Arena, Access<'d>>
    for Core<'scope, 'd, M, R>
where
    R: event::Report<Event = Reported>,
    Self: Mode<'d>,
{
    type Report = R;

    unsafe fn parts(
        &mut self,
    ) -> (
        &mut Engine,
        &'d flight::Arena,
        Access<'d>,
        &mut R,
        &mut Option<register::Source<'d>>,
        &mut bool,
    ) {
        (
            &mut *self.driver.local.backend,
            self.driver.local.flights,
            self.driver.local.driver.descriptors(),
            &mut *self.driver.report,
            &mut self.driver.source,
            &mut self.driver.pending,
        )
    }
}

impl<'run, 'd, Report: event::Report<Event = crate::Reported>> Boot<'run, 'd, Report> {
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

impl<'scope, 'd, M, Report: event::Report<Event = crate::Reported>> Core<'scope, 'd, M, Report> {
    pub(crate) fn dispatch<'p, Q, O>(
        &mut self,
        mut pending: <Self as Mode<'d, Q, O>>::Pending<'p>,
        observer: &O,
    ) -> Result<
        (
            ControlFlow<<Self as Mode<'d, Q, O>>::Held, engine::Drain>,
            ControlFlow<()>,
        ),
        drive::Error,
    >
    where
        'd: 'p,
        Self: Mode<
                'd,
                Q,
                O,
                Event = event::raw::Completion<'d, flight::Complete<'d>>,
                Work = schedule::Turn<'scope, 'd>,
            > + engine::raw::Owner<'d, crate::Engine, flight::Arena, Access<'d>, Report = Report>,
        O: executor::Startup<Q>,
    {
        let (reactor, work) = self.turn.split();
        if let ControlFlow::Break(value) =
            <Self as Mode<'d, Q, O>>::replay(self, work, &mut pending)
        {
            return Ok((ControlFlow::Break(value), ControlFlow::Continue(())));
        }
        reactor.reclaim(&mut *self.driver);
        Ok(crate::Engine::dispatch(
            self,
            &reactor.quota,
            work,
            &mut pending,
            observer,
        )?)
    }

    pub(crate) fn park(
        &mut self,
        events: ControlFlow<<Self as Mode<'d>>::Held, engine::Drain>,
        status: ControlFlow<()>,
    ) -> Result<ControlFlow<(), bool>, poll::Error>
    where
        Self: Mode<'d>,
    {
        <Self as Mode<'d>>::park(self);
        self.parked(events, status)
    }

    fn parked<H>(
        &mut self,
        events: ControlFlow<H, engine::Drain>,
        status: ControlFlow<()>,
    ) -> Result<ControlFlow<(), bool>, poll::Error> {
        if status.is_break() {
            return Ok(ControlFlow::Break(()));
        }
        Ok(ControlFlow::Continue(self.quiesce(events)?))
    }

    pub(crate) fn quiesce<H>(
        &mut self,
        events: ControlFlow<H, engine::Drain>,
    ) -> Result<bool, poll::Error> {
        match events {
            ControlFlow::Break(_) => Ok(false),
            ControlFlow::Continue(engine::Drain::Pending) => {
                let _commit = self.sync()?;
                Ok(false)
            }
            ControlFlow::Continue(engine::Drain::Drained) => Ok(true),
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

    pub(crate) fn is_quiet(&self) -> bool {
        !self.turn.is_exhausted() && !self.driver.driver_ref().ready().has_ready()
    }
}

impl<'scope, 'turn, 'app, 'd: 'app, D, P, S, Report: event::Report<Event = crate::Reported>>
    Core<'scope, 'd, modes::App<'turn, 'app, 'd, D, P, S>, Report>
where
    D: executor::raw::App<'d>,
    P: lending::raw::Project<App = D>,
{
    pub(crate) fn park_native(&mut self) {
        if D::PARK {
            let stored = self.mode.token.pin_mut(self.mode.stored).project();
            // SAFETY: this exact installed root retains its admitted plan.
            unsafe {
                executor::raw::Flat::run::<D>(
                    stored.park,
                    lending::raw::Project::exclusive(stored.app),
                    self.turn.turn(),
                    &mut *self.driver,
                )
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
        D::progress::<STOP>(
            lending::raw::Project::shared(app),
            view,
            waits.as_deref_mut(),
        )?;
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
        if self.is_quiet() {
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
        events: ControlFlow<(), engine::Drain>,
        status: ControlFlow<()>,
    ) -> Result<ControlFlow<(), bool>, drive::Error>
    where
        Self: Mode<'d, Held = ()>,
    {
        <Self as Mode<'d>>::park(self);
        self.completed::<C>(events, status)
    }

    fn completed<C: Time>(
        &mut self,
        events: ControlFlow<(), engine::Drain>,
        status: ControlFlow<()>,
    ) -> Result<ControlFlow<(), bool>, drive::Error> {
        match self.parked(events, status)? {
            ControlFlow::Break(()) => return Ok(ControlFlow::Break(())),
            ControlFlow::Continue(false) => return Ok(ControlFlow::Continue(false)),
            ControlFlow::Continue(true) => {}
        }
        let fixed = !C::FIXED || {
            if !self.is_quiet() {
                false
            } else {
                let mut waits = schedule::Waits::new();
                self.progress::<false>(Some(&mut waits)).is_continue()
                    && match waits.as_ref() {
                        Some(schedule::Wait::Until(due)) => {
                            *due > self.driver.driver_ref().clock().now()
                        }
                        _ => true,
                    }
                    && !self.driver.driver_ref().has_deferred()
            }
        };
        let commit = self.sync()?;
        Ok(ControlFlow::Continue(
            fixed && matches!(commit, poll::Commit::Drained),
        ))
    }
}

impl<'turn, 'app, 'd: 'app, D, Report: event::Report<Event = crate::Reported>>
    Core<
        'turn,
        'd,
        modes::App<
            'turn,
            'app,
            'd,
            D,
            mem::ManuallyDrop<D>,
            (ControlFlow<(), engine::Drain>, ControlFlow<()>),
        >,
        Report,
    >
where
    D: executor::raw::App<'d>,
{
    pub fn step(&mut self) -> Option<(D::View<'_>, crate::control::Step<'_, 'd>)>
    where
        D: control::raw::Project<'d>,
    {
        let step = self.turn.turn().next_step(self.driver.context())?;
        let owner = lending::raw::Project::exclusive(
            self.mode.token.pin_mut(self.mode.stored).project().app,
        );
        // SAFETY: this is the exact installed pinned owner, borrowed only for this step.
        Some((unsafe { D::root(owner) }, step))
    }

    pub fn wait<C: Input<'d>>(
        mut self,
        source: C,
        timeout: time::Duration,
    ) -> Result<(), drive::Error> {
        let source = source
            .admit(self.driver.driver_ref().clock())
            .map_err(Into::into)?;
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
        match self.completed::<Wall>(events, status)? {
            ControlFlow::Break(()) => Err(drive::Error::Shutdown),
            ControlFlow::Continue(done) => Ok(done),
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Boot<'_, '_, ()>>() == 2 * mem::size_of::<usize>());
    assert!(mem::align_of::<Boot<'_, '_, ()>>() == mem::align_of::<usize>());
};
