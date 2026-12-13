use std::{ops::ControlFlow, time};

use dope_sys::{engine, io::reactor::event};

use crate::{
    control,
    driver::{
        life,
        result::poll,
        schedule::{self, state},
    },
    executor::{
        self,
        drive::{
            self,
            clock::{Input, Time, Wall},
            turn::modes::{self, Handler},
        },
    },
    ring::sealed::dispatch,
    topology::lending,
};

type Progress<H> = (ControlFlow<H, engine::Drain>, ControlFlow<()>);

pub struct Core<'turn, 'd, M, Report> {
    pub(crate) driver: &'turn mut life::Lifecycle<'d, Report>,
    pub(crate) turn: state::Guard<'turn, 'd>,
    pub(crate) mode: M,
}

impl<'scope, 'd, M, Report: event::Report<Event = crate::Reported>> Core<'scope, 'd, M, Report> {
    pub(crate) fn dispatch<'p, Q, O>(
        &mut self,
        mut pending: <Self as Handler<'d>>::Pending<'p>,
        observer: &O,
    ) -> Result<Progress<<Self as Handler<'d>>::Held>, drive::Error>
    where
        'd: 'p,
        Self: Handler<'d, Report = Report, Work = schedule::Turn<'scope, 'd>>,
        O: executor::Startup<Q>,
    {
        let (reactor, work) = self.turn.split();
        if let ControlFlow::Break(value) = self.replay(work, &mut pending) {
            return Ok((ControlFlow::Break(value), ControlFlow::Continue(())));
        }
        reactor.reclaim(&mut *self.driver);
        dispatch::run::<Q, _, _, _>(self, &reactor.quota, work, &mut pending, observer)
    }

    pub(crate) fn park(
        &mut self,
        events: ControlFlow<<Self as Handler<'d>>::Held, engine::Drain>,
        status: ControlFlow<()>,
    ) -> Result<ControlFlow<(), bool>, poll::Error>
    where
        Self: Handler<'d>,
    {
        <Self as Handler<'d>>::park(self);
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

impl<'app, 'd: 'app, D, P, S, Report: event::Report<Event = crate::Reported>>
    Core<'_, 'd, modes::App<'_, 'app, 'd, D, P, S>, Report>
where
    D: executor::raw::App<'d>,
    P: lending::Project<D>,
{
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
            lending::Project::<D>::shared(app),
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
        Self: Handler<'d, Held = ()>,
    {
        <Self as Handler<'d>>::park(self);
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
    Core<'turn, 'd, modes::App<'turn, 'app, 'd, D, D, Progress<()>>, Report>
where
    D: executor::raw::App<'d>,
{
    pub fn step(&mut self) -> Option<(D::View<'_>, crate::control::Step<'_, 'd>)>
    where
        D: control::raw::Project<'d>,
    {
        let turn = self.turn.turn();
        let work = turn.app();
        let Some(grant) = self
            .mode
            .grant
            .take()
            .filter(|_grant| !D::PARK || work.remaining() != 0)
        else {
            work.defer();
            return None;
        };
        let step = turn.next_step(self.driver.context())?;
        let _permit = grant.commit();
        Some((control::Installed::from_turn(&mut self.mode).view(), step))
    }

    pub fn wait<C: Input<'d>>(
        mut self,
        source: C,
        timeout: time::Duration,
    ) -> Result<(), drive::Error> {
        let source = source
            .admit(self.driver.driver_ref().clock())
            .map_err(Into::into)?;
        let (events, status) = self.mode.progress;
        executor::raw::Flat::run(&mut self);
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
        let (events, status) = self.mode.progress;
        executor::raw::Flat::run(&mut self);
        match self.completed::<Wall>(events, status)? {
            ControlFlow::Break(()) => Err(drive::Error::Shutdown),
            ControlFlow::Continue(done) => Ok(done),
        }
    }
}
