use std::{ops::ControlFlow, pin, time};

use o3::base::{
    cell::{brand, region},
    time::Positive,
};

use crate::{
    client,
    driver::{self, life, schedule::clock as sample},
    executor::{
        self, drain,
        drive::{
            self, clock, serve,
            turn::{modes, scope},
        },
        root,
    },
    io::Event,
    topology::lending,
};

pub struct App<'app, 'env: 'd, 'd: 'app, D: executor::raw::Layout<'d>, Report, Q = ()> {
    pub(crate) core: &'app mut life::Core<'env, 'd, Q, Report>,
    pub(crate) stored:
        pin::Pin<&'app region::Value<brand::Identity<'d>, executor::raw::Stored<D, D::ParkPlan>>>,
    pub(crate) install: life::Install<'app, 'd>,
}

impl<'app, 'env: 'd, 'd: 'app, D, Q, Report: crate::io::Report> App<'app, 'env, 'd, D, Report, Q>
where
    D: executor::raw::Layout<'d>,
{
    pub fn state_token(&mut self) -> &mut region::Token<region::Identity<'d, 1>> {
        &mut self.core.driver().regions_mut().1
    }

    pub fn provide<'provider, P: client::Provider<'d>>(
        &self,
        provider: pin::Pin<&'provider P>,
    ) -> P::Client<'provider>
    where
        'app: 'provider,
    {
        P::provide(client::Context::new(provider))
    }

    pub fn root_client(&mut self) -> <D::Provider as client::Provider<'d>>::Client<'app>
    where
        D: lending::Root<'d>,
        D::Provider: 'app,
    {
        let root = self.core.token.borrow_pin(self.stored).project_ref().app;
        let provider = lending::Root::provider(root);
        client::Provider::provide(client::Context::new(provider))
    }

    pub fn client<P>(
        &mut self,
        select: impl for<'borrow> FnOnce(pin::Pin<&'borrow D>) -> pin::Pin<&'borrow P>,
    ) -> <P::Provider as client::Provider<'d>>::Client<'app>
    where
        P: lending::Root<'d>,
        P::Provider: 'app,
    {
        let root = select(self.core.token.borrow_pin(self.stored).project_ref().app);
        let provider = lending::Root::provider(root);
        client::Provider::provide(client::Context::new(provider))
    }

    pub fn inspect(&mut self) -> pin::Pin<&D> {
        self.core.token.borrow_pin(self.stored).project_ref().app
    }
}

impl<'app, 'env: 'd, 'd: 'app, D, Q, Report: crate::io::Report> App<'app, 'env, 'd, D, Report, Q>
where
    D: executor::raw::App<'d>,
    Q: executor::Startup,
{
    pub fn turn_wall(
        &mut self,
    ) -> Result<
        scope::Core<
            '_,
            'd,
            modes::App<
                '_,
                'app,
                'd,
                D,
                (
                    ControlFlow<(), driver::result::poll::Drain>,
                    ControlFlow<()>,
                ),
            >,
            Report,
        >,
        drive::Error,
    > {
        self.turn_with(clock::wall())
    }

    pub fn turn(
        &mut self,
        source: clock::Bound<clock::Span>,
    ) -> Result<
        scope::Core<
            '_,
            'd,
            modes::App<
                '_,
                'app,
                'd,
                D,
                (
                    ControlFlow<(), driver::result::poll::Drain>,
                    ControlFlow<()>,
                ),
            >,
            Report,
        >,
        drive::Error,
    > {
        self.turn_with(source)
    }

    fn turn_with<C: clock::Time>(
        &mut self,
        source: C,
    ) -> Result<
        scope::Core<
            '_,
            'd,
            modes::App<
                '_,
                'app,
                'd,
                D,
                (
                    ControlFlow<(), driver::result::poll::Drain>,
                    ControlFlow<()>,
                ),
            >,
            Report,
        >,
        drive::Error,
    > {
        let observer = self.core.source;
        let tick = source.tick()?;
        let (mut core, pending) = self.begin(tick);
        let (events, status) = core.dispatch_native::<Q, Q>(pending, observer)?;
        core.activate(None);
        Ok(core.prepare(events, status))
    }

    pub fn complete(&mut self, source: clock::Bound<clock::Span>) -> Result<(), drive::Error> {
        let observer = self.core.source;
        match self.complete_with(source, observer)? {
            ControlFlow::Break(()) => Err(drive::Error::Shutdown),
            ControlFlow::Continue(()) => Ok(()),
        }
    }

    pub fn drive<R>(&mut self, root: R) -> Result<R::Output, drive::Error>
    where
        R: root::Root<'d>,
    {
        let observer = self.core.source;
        self.drive_with(clock::wall(), root, observer)
    }

    pub fn drive_for<R>(
        &mut self,
        timeout: time::Duration,
        root: R,
    ) -> Result<R::Output, drive::Error>
    where
        R: root::Root<'d>,
    {
        let observer = self.core.source;
        self.drive_with(clock::Bound::until(clock::wall(), timeout)?, root, observer)
    }

    pub fn drive_at<R>(
        &mut self,
        now: sample::Deadline<'d>,
        root: R,
    ) -> Result<R::Output, drive::Error>
    where
        R: root::Root<'d>,
    {
        self.core.check_time(now.into_raw())?;
        let observer = self.core.source;
        self.drive_with(now, root, observer)
    }

    pub fn drive_at_for<R>(
        &mut self,
        now: sample::Deadline<'d>,
        timeout: time::Duration,
        root: R,
    ) -> Result<R::Output, drive::Error>
    where
        R: root::Root<'d>,
    {
        self.core.check_time(now.into_raw())?;
        let observer = self.core.source;
        self.drive_with(clock::Bound::until(now, timeout)?, root, observer)
    }

    pub fn run(&mut self) -> Result<executor::Requested<Q>, drive::Error> {
        serve::run(self, clock::wall())?;
        Ok(executor::Requested::new())
    }

    pub fn run_for(
        &mut self,
        timeout: time::Duration,
    ) -> Result<executor::Requested<Q>, drive::Error> {
        let source = clock::Bound::until(clock::wall(), timeout)?;
        serve::run(self, source)?;
        Ok(executor::Requested::new())
    }

    pub fn run_drain(&mut self, timeout: Positive) -> Result<drain::Report<Q>, drive::Error>
    where
        D: executor::raw::Drain<'d>,
    {
        serve::run(self, clock::wall())?;
        let source = clock::Bound::until(clock::wall(), timeout.get())?;
        let outcome = drain::run(self, source)?;
        Ok(drain::Report::new(executor::Requested::new(), outcome))
    }

    pub fn drive_drain<R>(
        &mut self,
        timeout: Positive,
        root: R,
    ) -> Result<ControlFlow<R::Output, drain::Report<Q>>, drive::Error>
    where
        D: executor::raw::Drain<'d>,
        R: root::Root<'d>,
    {
        match self.drive_until(root)? {
            ControlFlow::Break(output) => Ok(ControlFlow::Break(output)),
            ControlFlow::Continue(requested) => {
                let source = clock::Bound::until(clock::wall(), timeout.get())?;
                let outcome = drain::run(self, source)?;
                Ok(ControlFlow::Continue(drain::Report::new(
                    requested, outcome,
                )))
            }
        }
    }

    pub(crate) fn begin(
        &mut self,
        tick: sample::Sample,
    ) -> (
        scope::Core<'_, 'd, modes::App<'_, 'app, 'd, D>, Report>,
        &mut Option<Event<'d>>,
    ) {
        let life::Core {
            token,
            lifecycle: driver,
            work,
            pending,
            ..
        } = &mut *self.core;
        let turn = work.begin_at(tick);
        let park = if D::PARK {
            turn.turn().app().lease()
        } else {
            None
        };
        let mode = modes::App {
            stored: self.stored,
            token,
            state: park,
        };
        (scope::Core { driver, turn, mode }, pending)
    }

    pub(crate) fn driver_ref(&self) -> driver::Reference<'d> {
        self.core.driver_ref()
    }
}
