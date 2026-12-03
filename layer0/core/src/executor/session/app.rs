use dope_sys::{engine::Drain, io::reactor::event};
use std::{
    mem::{self, MaybeUninit},
    ops::ControlFlow,
    pin, task,
};

use o3::base::{
    cell::{brand, region},
    time::Positive,
};
use o3::mem::slot;

use crate::{
    client,
    driver::{
        life,
        retained::flight,
        schedule::{clock::Sample, ready},
    },
    executor::{
        self, drain,
        drive::{
            self, block, clock, serve,
            turn::{modes, scope},
        },
        root,
    },
    topology::lending,
};

pub(crate) enum Outcome<O> {
    Complete(O),
    Shutdown(Option<O>),
}

impl<O> Outcome<O> {
    pub(crate) fn complete(self) -> Result<O, drive::Error> {
        match self {
            Self::Complete(output) => Ok(output),
            Self::Shutdown(_) => Err(drive::Error::Shutdown),
        }
    }
}

pub struct App<'app, 'env: 'd, 'd: 'app, D, Report, Q = (), S = mem::ManuallyDrop<D>>
where
    D: executor::raw::Layout<'d>,
    S: lending::raw::Project<App = D>,
{
    pub(crate) core: &'app mut life::Core<'env, 'd, Q, Report>,
    pub(crate) stored:
        pin::Pin<&'app region::Value<brand::Identity<'d>, executor::raw::Stored<S, D::ParkPlan>>>,
    pub(crate) install: life::Install<'app, 'd>,
}

impl<'app, 'env: 'd, 'd: 'app, D, Q, Report: event::Report<Event = crate::Reported>>
    App<'app, 'env, 'd, D, Report, Q>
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
        let root = lending::raw::Project::shared(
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
        let root = select(lending::raw::Project::shared(
            self.core.token.borrow_pin(self.stored).project_ref().app,
        ));
        let provider = lending::Root::provider(root);
        client::Provider::provide(client::Context::new(provider))
    }

    pub fn inspect(&mut self) -> pin::Pin<&D> {
        lending::raw::Project::shared(self.core.token.borrow_pin(self.stored).project_ref().app)
    }
}

impl<'app, 'env: 'd, 'd: 'app, D, Q, Report: event::Report<Event = crate::Reported>>
    App<'app, 'env, 'd, D, Report, Q>
where
    D: executor::raw::App<'d>,
    Q: executor::Startup,
{
    pub fn turn<C: clock::Input<'d>>(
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
                mem::ManuallyDrop<D>,
                (ControlFlow<(), Drain>, ControlFlow<()>),
            >,
            Report,
        >,
        drive::Error,
    > {
        let source = source
            .admit(self.core.driver_ref().clock())
            .map_err(Into::into)?;
        let observer = self.core.source;
        let tick = source.tick()?;
        let (mut core, pending) = self.begin(tick);
        let (events, status) = core.dispatch::<Q, Q>(pending, observer)?;
        ready::activate(&mut core, None);
        let scope::Core {
            driver,
            mut turn,
            mode,
        } = core;
        let modes::App {
            stored,
            token,
            state,
        } = mode;
        turn.expire();
        drop(state);
        Ok(scope::Core {
            driver,
            turn,
            mode: modes::App {
                stored,
                token,
                state: (events, status),
            },
        })
    }

    pub fn complete(&mut self, source: clock::Bound<clock::Span>) -> Result<(), drive::Error> {
        let observer = self.core.source;
        match self.settle(source, observer)? {
            ControlFlow::Break(()) => Err(drive::Error::Shutdown),
            ControlFlow::Continue(()) => Ok(()),
        }
    }

    pub fn drive<R>(&mut self, root: R) -> Result<R::Output, drive::Error>
    where
        R: root::Root<'d>,
    {
        let observer = self.core.source;
        self.poll_root(clock::wall(), root, observer)?.complete()
    }

    pub fn drive_on<C: clock::Input<'d>, R>(
        &mut self,
        source: C,
        root: R,
    ) -> Result<R::Output, drive::Error>
    where
        R: root::Root<'d>,
    {
        let source = source
            .admit(self.core.driver_ref().clock())
            .map_err(Into::into)?;
        let observer = self.core.source;
        self.poll_root(source, root, observer)?.complete()
    }

    pub fn run<C: clock::Input<'d>>(
        &mut self,
        source: C,
    ) -> Result<executor::Requested<Q>, drive::Error> {
        let source = source
            .admit(self.core.driver_ref().clock())
            .map_err(Into::into)?;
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
            ControlFlow::Continue(request) => {
                let source = clock::Bound::until(clock::wall(), timeout.get())?;
                let outcome = drain::run(self, source)?;
                Ok(ControlFlow::Continue(drain::Report::new(request, outcome)))
            }
        }
    }

    pub fn drive_until<R>(
        &mut self,
        root: R,
    ) -> Result<ControlFlow<R::Output, executor::Requested<Q>>, drive::Error>
    where
        R: root::Root<'d>,
    {
        let observer = self.core.source;
        Ok(match self.poll_root(clock::wall(), root, observer)? {
            Outcome::Complete(output) | Outcome::Shutdown(Some(output)) => {
                ControlFlow::Break(output)
            }
            Outcome::Shutdown(None) => ControlFlow::Continue(executor::Requested::new()),
        })
    }

    pub(crate) fn settle<C, O>(
        &mut self,
        source: C,
        observer: &O,
    ) -> Result<ControlFlow<()>, drive::Error>
    where
        C: clock::Time,
        O: executor::Startup<Q>,
    {
        loop {
            let tick = source.tick()?;
            let (mut core, pending) = self.begin(tick);
            let (events, status) = core.dispatch::<Q, O>(pending, observer)?;
            ready::activate(&mut core, None);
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
    ) -> Result<Outcome<R::Output>, drive::Error>
    where
        R: root::Root<'d>,
        C: clock::Time,
        O: executor::Startup<Q>,
    {
        let slot = block::make_slot(self.core.driver_ref())?;
        let wake = slot.target();
        let mut place = MaybeUninit::uninit();
        let mut root = slot::raw::Vacant::new(&mut place).insert(root);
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
                ready::activate(&mut core, Some((&slot, &mut observed)));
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
                // SAFETY: this final slot retains R at the same address through Drop.
                let pinned = unsafe { pin::Pin::new_unchecked(root.get_mut()) };
                R::poll(root::Context::new(
                    pinned,
                    wake,
                    core.turn.turn().app(),
                    core.driver.context(),
                ))
            };
            first = false;
            match output {
                task::Poll::Ready(output) => {
                    drop(root);
                    let state = core.complete::<C>(events, status)?;
                    drop(core);
                    let state = match state {
                        ControlFlow::Break(()) => ControlFlow::Break(()),
                        ControlFlow::Continue(true) => ControlFlow::Continue(()),
                        ControlFlow::Continue(false) => self.settle(source, observer)?,
                    };
                    return Ok(match state {
                        ControlFlow::Break(()) => Outcome::Shutdown(Some(output)),
                        ControlFlow::Continue(()) => Outcome::Complete(output),
                    });
                }
                task::Poll::Pending => match core.park(events, status)? {
                    ControlFlow::Break(()) => return Ok(Outcome::Shutdown(None)),
                    ControlFlow::Continue(true) => core.wait_native(source)?,
                    ControlFlow::Continue(false) => {}
                },
            }
        }
    }
}
use crate::executor::drive::clock::Time as _;

impl<'app, 'env: 'd, 'd: 'app, D, Q, Report: event::Report<Event = crate::Reported>, S>
    App<'app, 'env, 'd, D, Report, Q, S>
where
    D: executor::raw::App<'d>,
    S: lending::raw::Project<App = D>,
{
    pub(crate) fn begin(
        &mut self,
        tick: Sample,
    ) -> (
        scope::Core<'_, 'd, modes::App<'_, 'app, 'd, D, S>, Report>,
        &mut Option<event::raw::Completion<'d, flight::Complete<'d>>>,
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
}
