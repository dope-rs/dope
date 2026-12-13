use dope_sys::{engine, io::reactor::event};
use std::{ops::ControlFlow, pin, task, time};

use o3::base::{
    cell::{brand, region},
    time::Positive,
};

use crate::{
    client, control,
    driver::{
        life,
        result::poll,
        schedule::{self, clock::Sample, ready},
    },
    executor::{
        self, drain,
        drive::{
            self, block, clock,
            turn::{modes, scope},
        },
        root,
        session::Permit,
    },
    io::event::Retained,
    topology::lending,
};

type Dispatched<'turn, 'app, 'd, D, Report> =
    scope::Core<'turn, 'd, modes::App<'turn, 'app, 'd, D, D, Progress>, Report>;

type Progress = (ControlFlow<(), engine::Drain>, ControlFlow<()>);

pub struct App<'app, 'env: 'd, 'd: 'app, D, Report, Q = (), S = D>
where
    D: executor::raw::Layout<'d>,
    S: lending::Project<D>,
{
    pub(crate) core: &'app mut life::Core<'env, 'd, Q, Report>,
    pub(crate) stored:
        pin::Pin<&'app region::Value<brand::Identity<'d>, executor::raw::Stored<S, D::ParkPlan>>>,
    pub(crate) install: life::Install<'app, 'd>,
}

impl<'app, 'd, D, Q, Report: event::Report<Event = crate::Reported>> App<'app, '_, 'd, D, Report, Q>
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

    pub fn root_client<'client>(&mut self) -> <D::Provider as client::Provider<'d>>::Client<'client>
    where
        'app: 'client,
        D: lending::Root<'d>,
        D::Provider: 'client,
    {
        let root = lending::Project::<D>::shared(
            self.core.token.borrow_pin(self.stored).project_ref().app,
        );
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
        let root = select(lending::Project::<D>::shared(
            self.core.token.borrow_pin(self.stored).project_ref().app,
        ));
        let provider = lending::Root::provider(root);
        client::Provider::provide(client::Context::new(provider))
    }

    pub fn inspect(&mut self) -> pin::Pin<&D> {
        lending::Project::<D>::shared(self.core.token.borrow_pin(self.stored).project_ref().app)
    }
}

impl<'app, 'd, D, Q, Report: event::Report<Event = crate::Reported>> App<'app, '_, 'd, D, Report, Q>
where
    D: executor::raw::App<'d>,
    Q: executor::Startup,
{
    pub(crate) fn admit<C: clock::Input<'d>>(&self, source: C) -> Result<C::Source, drive::Error> {
        ready::check::<D>(&self.core.lifecycle)?;
        source
            .admit(self.core.driver_ref().clock())
            .map_err(Into::into)
    }

    pub fn turn<C: clock::Input<'d>>(
        &mut self,
        source: C,
    ) -> Result<Dispatched<'_, 'app, 'd, D, Report>, drive::Error> {
        let source = self.admit(source)?;
        let observer = self.core.source;
        let (mut core, progress) = self.dispatch(source.tick()?, observer)?;
        core.turn.expire();
        let grant = if D::PARK {
            core.mode.grant
        } else {
            core.turn.turn().app().lease()
        };
        Ok(scope::Core {
            driver: core.driver,
            turn: core.turn,
            mode: modes::App {
                stored: core.mode.stored,
                permit: core.mode.permit,
                token: core.mode.token,
                grant,
                progress,
            },
        })
    }

    pub fn complete(&mut self, source: clock::Bound<clock::Span>) -> Result<(), drive::Error> {
        let observer = self.core.source;
        match self.settle(self.admit(source)?, observer)? {
            ControlFlow::Break(()) => Err(drive::Error::Shutdown),
            ControlFlow::Continue(()) => Ok(()),
        }
    }

    pub fn run<C: clock::Input<'d>>(
        &mut self,
        source: C,
    ) -> Result<executor::Requested<Q>, drive::Error> {
        let source = self.admit(source)?;
        let observer = self.core.source;
        loop {
            let (mut core, (events, status)) = self.dispatch(source.tick()?, observer)?;
            match core.park(events, status)? {
                ControlFlow::Break(()) => return Ok(executor::Requested::new()),
                ControlFlow::Continue(true) => core.wait_native(source)?,
                ControlFlow::Continue(false) => {}
            }
        }
    }

    pub fn drive_drain<C: clock::Input<'d>, R>(
        &mut self,
        source: C,
        timeout: Positive,
        root: R,
    ) -> Result<ControlFlow<R::Output, drain::Report<Q>>, drive::Error>
    where
        D: drain::Drain<'d>,
        R: root::Root<'d>,
    {
        let source = self.admit(source)?;
        let observer = self.core.source;
        let request = match self.poll_root(source, root, observer)? {
            ControlFlow::Break(output) => return Ok(ControlFlow::Break(output)),
            ControlFlow::Continue(request) => request,
        };
        let source = clock::Bound::until(source, timeout.get())?;
        {
            let (mut core, _) = self.dispatch(source.start(), observer)?;
            D::begin(
                control::Installed::from_turn(&mut core.mode),
                core.turn.turn(),
                &mut *core.driver,
            );
        }
        let outcome = loop {
            let tick = match source.elapsed() {
                Ok(tick) => tick,
                Err(clock::Elapsed) => {
                    let (mut core, _) = self.dispatch(source.start(), observer)?;
                    D::force(
                        control::Installed::from_turn(&mut core.mode),
                        core.turn.turn(),
                        &mut *core.driver,
                    );
                    break drain::Outcome::Forced;
                }
            };
            let (mut core, (events, _)) = self.dispatch(tick, observer)?;
            <_ as modes::Handler<'d>>::park(&mut core);
            if !core.quiesce(events)? {
                continue;
            }
            let mut waits = schedule::Waits::new();
            let drain = <D as drain::Drain<'d>>::progress(
                lending::Project::<D>::shared(
                    core.mode
                        .token
                        .borrow_pin(core.mode.stored)
                        .project_ref()
                        .app,
                ),
                &core.driver.local.region.0,
                Some(&mut waits),
            );
            let span = if core.is_quiet() {
                if drain.is_continue() && waits.as_ref().is_none() {
                    break drain::Outcome::Quiesced;
                }
                let app = core.progress::<false>(if drain.is_continue() {
                    Some(&mut waits)
                } else {
                    None
                });
                if app.is_break() || drain.is_break() {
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
            core.wait_for(span, source)?;
        };
        Ok(ControlFlow::Continue(drain::Report::new(request, outcome)))
    }

    pub fn drive_until<C: clock::Input<'d>, R>(
        &mut self,
        source: C,
        root: R,
    ) -> super::Driven<R::Output, Q>
    where
        R: root::Root<'d>,
    {
        let source = self.admit(source)?;
        self.poll_root(source, root, self.core.source)
    }

    fn settle<C, O>(&mut self, source: C, observer: &O) -> Result<ControlFlow<()>, drive::Error>
    where
        C: clock::Time,
        O: executor::Startup<Q>,
    {
        loop {
            let (mut core, (events, status)) = self.dispatch(source.tick()?, observer)?;
            match core.complete::<C>(events, status)? {
                ControlFlow::Break(()) => return Ok(ControlFlow::Break(())),
                ControlFlow::Continue(true) => return Ok(ControlFlow::Continue(())),
                ControlFlow::Continue(false) => {}
            }
        }
    }

    pub(crate) fn poll_root<R, C, O>(
        &mut self,
        source: C,
        root: R,
        observer: &O,
    ) -> super::Driven<R::Output, Q>
    where
        R: root::Root<'d>,
        C: clock::Time,
        O: executor::Startup<Q>,
    {
        let slot = block::make_slot(self.core.driver_ref())?;
        let wake = slot.target();
        let (output, mut core, events, status) = {
            let mut root = pin::pin!(root);
            let mut first = true;
            loop {
                let tick = source.tick()?;
                let (mut core, pending) = self.begin(tick);
                let events;
                let status;
                let output = 'poll: {
                    let permit = core.turn.turn().app().lease();
                    (events, status) = core.dispatch::<Q, O>(pending, observer)?;
                    let mut observed = slot.take();
                    ready::try_activate(&mut core, Some((&slot, &mut observed)))?;
                    if !first && !matches!(observed, ready::Readiness::Ready) {
                        drop(permit);
                        break 'poll task::Poll::Pending;
                    }
                    if R::ADMITTED {
                        let Some(permit) = permit else {
                            wake.wake();
                            break 'poll task::Poll::Pending;
                        };
                        let _permit = permit.commit();
                    } else {
                        drop(permit);
                    }
                    R::poll(root::Context::new(
                        root.as_mut(),
                        wake,
                        core.turn.turn().app(),
                        core.driver.context(),
                    ))
                };
                first = false;
                match output {
                    task::Poll::Ready(output) => break (output, core, events, status),
                    task::Poll::Pending => match core.park(events, status)? {
                        ControlFlow::Break(()) => {
                            return Ok(ControlFlow::Continue(executor::Requested::new()));
                        }
                        ControlFlow::Continue(true) => core.wait_native(source)?,
                        ControlFlow::Continue(false) => {}
                    },
                }
            }
        };
        let state = core.complete::<C>(events, status)?;
        drop(core);
        let state = match state {
            ControlFlow::Break(()) => ControlFlow::Break(()),
            ControlFlow::Continue(true) => ControlFlow::Continue(()),
            ControlFlow::Continue(false) => self.settle(source, observer)?,
        };
        if state.is_break() {
            self.core.lifecycle.pending = Some(life::Shutdown::Observed);
        }
        Ok(ControlFlow::Break(output))
    }
}
use crate::executor::drive::clock::Time as _;

type Active<'turn, 'app, 'd, D, S, Report> =
    scope::Core<'turn, 'd, modes::App<'turn, 'app, 'd, D, S>, Report>;

type Beginning<'turn, 'app, 'd, D, S, Report> = (
    Active<'turn, 'app, 'd, D, S, Report>,
    &'turn mut Option<Retained<'d>>,
);

impl<'app, 'd, D, Q, Report: event::Report<Event = crate::Reported>, S>
    App<'app, '_, 'd, D, Report, Q, S>
where
    D: executor::raw::App<'d> + 'app,
    S: lending::Project<D>,
    Q: executor::Startup,
{
    pub(super) fn quiesce(&mut self, source: impl clock::Time) -> Result<(), drive::Error> {
        ready::check::<D>(&self.core.lifecycle)?;
        let observer = self.core.source;
        loop {
            let (mut core, (events, _)) = self.dispatch(source.quiesce()?, observer)?;
            if matches!(&events, ControlFlow::Continue(engine::Drain::Drained))
                && core.is_quiet()
                && {
                    let mut waits = schedule::Waits::new();
                    core.progress::<true>(Some(&mut waits)).is_continue()
                        && waits.as_ref().is_none()
                }
            {
                match core.sync()? {
                    poll::Commit::Drained => return Ok(()),
                    poll::Commit::Pending => continue,
                }
            }
            <_ as modes::Handler<'d>>::park(&mut core);
            if !core.quiesce(events)? {
                continue;
            }
            let mut waits = schedule::Waits::new();
            let progress = core.progress::<true>(Some(&mut waits));
            let span = if core.is_quiet() && progress.is_continue() {
                match waits.as_ref() {
                    None => match core.sync()? {
                        poll::Commit::Drained => return Ok(()),
                        poll::Commit::Pending => continue,
                    },
                    Some(schedule::Wait::Event(_)) => None,
                    Some(schedule::Wait::Until(due)) => Some(source.timeout(*due)),
                }
            } else {
                Some(time::Duration::ZERO)
            };
            core.wait_for(span, source)?;
        }
    }

    fn dispatch<O: executor::Startup<Q>>(
        &mut self,
        tick: Sample,
        observer: &O,
    ) -> Result<(Active<'_, 'app, 'd, D, S, Report>, Progress), drive::Error> {
        let (mut core, pending) = self.begin(tick);
        let progress = core.dispatch::<Q, O>(pending, observer)?;
        ready::try_activate(&mut core, None)?;
        Ok((core, progress))
    }

    fn begin(&mut self, tick: Sample) -> Beginning<'_, 'app, 'd, D, S, Report> {
        let permit = Permit::installed(self);
        let life::Core {
            token,
            lifecycle: driver,
            work,
            pending,
            ..
        } = &mut *self.core;
        let turn = work.begin_at(tick);
        let grant = if D::PARK {
            turn.turn().app().lease()
        } else {
            None
        };
        let mode = modes::App {
            stored: self.stored,
            permit,
            token,
            grant,
            progress: (),
        };
        (scope::Core { driver, turn, mode }, pending)
    }
}

impl<'d, D, Report: event::Report<Event = crate::Reported>, Q> root::Runner<'d>
    for App<'_, '_, 'd, D, Report, Q>
where
    D: executor::raw::App<'d>,
    Q: executor::Startup,
{
    fn identity(&self) -> root::Origin<'d> {
        root::Origin(self.core.driver_ref().brand)
    }

    fn run_turns<C: clock::Input<'d>, R>(
        &mut self,
        source: C,
        root: R,
    ) -> Result<R::Output, drive::Error>
    where
        R: root::Root<'d>,
    {
        let source = self.admit(source)?;
        let observer = self.core.source;
        self.poll_root(source, root, observer)?
            .break_value()
            .ok_or(drive::Error::Shutdown)
    }
}
