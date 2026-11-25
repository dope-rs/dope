use o3::mem::slot;
use std::{mem::MaybeUninit, ops::ControlFlow, pin, task};

use dope_core::{
    driver,
    driver::{
        result::poll,
        schedule::{ready, ready::Target},
    },
    io::{Event, event::Kind},
};
use drive::turn;
use turn::{modes, routes, scope::Core};

use crate::executor::{self, boot, drive, root};

const READY_ROUNDS: usize = 2;

#[must_use]
pub(crate) struct Ready<'turn, 'd, M: modes::Mode<'d>> {
    pub(super) core: Core<'turn, 'd, M>,
    events: ControlFlow<M::Held, poll::Drain>,
    pub(super) status: turn::Status,
}

pub(crate) struct RootReady<'turn, 'd, M: modes::Mode<'d>> {
    ready: Ready<'turn, 'd, M>,
    root: ready::Readiness,
}

impl<'turn, 'app, 'd: 'app, D, S> Ready<'turn, 'd, modes::App<'turn, 'app, 'd, D, S>>
where
    D: executor::raw::App<'d>,
{
    pub(super) fn new(
        core: Core<'turn, 'd, modes::App<'turn, 'app, 'd, D, S>>,
        pending: &mut Option<Event<'d>>,
        shutdown: impl FnMut() -> turn::Status,
    ) -> Result<Self, drive::Error> {
        let mut ready = Self::observe(core, pending, shutdown)?;
        ready.activate(None);
        Ok(ready)
    }

    fn observe(
        mut core: Core<'turn, 'd, modes::App<'turn, 'app, 'd, D, S>>,
        pending: &mut Option<Event<'d>>,
        mut shutdown: impl FnMut() -> turn::Status,
    ) -> Result<Self, drive::Error> {
        let mut status = turn::Status::Active;
        let events = {
            let (lane, work) = core.turn.split();
            let held = pending.take();
            let mut emit = |event: slot::Occupied<'_, Event<'d>>,
                            driver: &mut driver::Context<'_, 'd>| {
                if matches!(event.as_ref(), Kind::Shutdown) {
                    drop(event);
                    status = shutdown();
                    ControlFlow::Continue(())
                } else {
                    core.mode
                        .view
                        .dispatch(core.mode.token, event, work.reborrow(), driver)
                        .map_break(|event| {
                            std::mem::forget(pending.replace(event.into_inner()));
                        })
                }
            };
            if held.is_some_and(|event| {
                let mut output = MaybeUninit::uninit();
                emit(
                    slot::Vacant::new(&mut output).insert(event),
                    &mut core.driver,
                )
                .is_break()
            }) {
                ControlFlow::Break(())
            } else {
                core.driver.dispatch(lane, emit)?
            }
        };

        Ok(Self {
            core,
            events,
            status,
        })
    }

    fn activate(
        &mut self,
        mut root: Option<(&ready::Slot<'d, routes::Wake>, &mut ready::Readiness)>,
    ) {
        let work = self.core.turn.turn();
        let mut rounds = self.core.turn.ready();
        let mut left = READY_ROUNDS;
        while left != 0 {
            left -= 1;
            let step = rounds.drain(|target| {
                self.core.mode.view.activate(
                    self.core.mode.token,
                    target,
                    work.reborrow(),
                    &mut self.core.driver.reborrow(),
                );
            });
            if step.is_none() {
                break;
            }
            if let Some((slot, observed)) = root.as_mut()
                && let ready::Readiness::Ready = slot.take()
            {
                **observed = ready::Readiness::Ready;
            }
            if rounds.is_exhausted() {
                break;
            }
        }
    }
}

impl<'turn, 'd, M> Ready<'turn, 'd, M>
where
    M: modes::Mode<'d>,
{
    pub(crate) fn park(
        mut self,
    ) -> Result<ControlFlow<(), Option<turn::Idle<'turn, 'd, M>>>, poll::Error> {
        M::park(&mut self.core);
        if matches!(self.status, turn::Status::Shutdown) {
            return Ok(ControlFlow::Break(()));
        }
        Ok(ControlFlow::Continue(self.into_idle()?))
    }

    pub(crate) fn quiesce(mut self) -> Result<Option<turn::Idle<'turn, 'd, M>>, poll::Error> {
        M::park(&mut self.core);
        self.into_idle()
    }

    fn into_idle(self) -> Result<Option<turn::Idle<'turn, 'd, M>>, poll::Error> {
        match self.events {
            ControlFlow::Break(_) => Ok(None),
            ControlFlow::Continue(poll::Drain::Pending) => {
                let _ = self.sync()?;
                Ok(None)
            }
            ControlFlow::Continue(poll::Drain::Drained) => Ok(Some(turn::Idle::new(self.core))),
        }
    }

    pub(crate) fn sync(mut self) -> Result<poll::Commit, poll::Error> {
        let work = self.core.turn.reactor();
        driver::Context::commit(&mut self.core.driver, work)
    }

    pub(crate) fn is_quiet(&self) -> bool {
        matches!(self.events, ControlFlow::Continue(poll::Drain::Drained)) && self.core.is_quiet()
    }
}

impl<'app, 'd: 'app, D, S> Ready<'_, 'd, modes::App<'_, 'app, 'd, D, S>>
where
    D: executor::raw::App<'d>,
{
    pub(crate) fn begin_drain(mut self)
    where
        D: executor::raw::Drain<'d>,
    {
        self.core.mode.view.begin_drain(
            self.core.mode.token,
            self.core.turn.turn(),
            self.core.driver.reborrow(),
        );
    }

    pub(crate) fn force_drain(mut self)
    where
        D: executor::raw::Drain<'d>,
    {
        self.core.mode.view.force_drain(
            self.core.mode.token,
            self.core.turn.turn(),
            self.core.driver.reborrow(),
        );
    }

    pub(crate) fn shutdown(&self) -> bool {
        let mut waits = driver::schedule::Waits::new();
        self.core.progress::<true>(Some(&mut waits)).is_continue() && waits.as_ref().is_none()
    }
}

impl<'turn, 'app, 'd: 'app, D, S> RootReady<'turn, 'd, modes::App<'turn, 'app, 'd, D, S>>
where
    D: executor::raw::App<'d>,
{
    pub(super) fn new_app(
        core: Core<'turn, 'd, modes::App<'turn, 'app, 'd, D, S>>,
        pending: &mut Option<Event<'d>>,
        root: &ready::Slot<'d, routes::Wake>,
        shutdown: impl FnMut() -> turn::Status,
    ) -> Result<Self, drive::Error> {
        let admission = core.turn.turn().app().lease();
        let mut ready = Ready::observe(core, pending, shutdown)?;
        let mut observed = root.take();
        ready.activate(Some((root, &mut observed)));
        drop(admission);
        Ok(Self {
            ready,
            root: observed,
        })
    }
}

impl<'turn, 'd> RootReady<'turn, 'd, modes::Boot> {
    pub(super) fn new_boot(
        mut core: Core<'turn, 'd, modes::Boot>,
        root: &ready::Slot<'d, routes::Wake>,
        mut shutdown: impl FnMut() -> turn::Status,
    ) -> Result<Self, drive::Error> {
        let mut status = turn::Status::Active;
        // Boot excludes live flights and lends no submission authority. Only
        // shutdown can reach delivery after the backend resolves its controls.
        let events = core.driver.dispatch(core.turn.reactor(), |_, _| {
            status = shutdown();
            ControlFlow::Continue(())
        })?;
        let root = root.take();
        Ok(Self {
            ready: Ready {
                core,
                events,
                status,
            },
            root,
        })
    }

    pub(crate) fn poll_boot<R>(
        self,
        root: R,
        wake: Target<'d>,
        cause: boot::Cause,
    ) -> (Ready<'turn, 'd, modes::Boot>, boot::Poll<R, R::Output>)
    where
        R: boot::Root<'d>,
    {
        let context = boot::Context::new(wake, self.ready.core.turn.turn().app(), cause);
        let output = R::poll(root, context);
        (self.skip(), output)
    }
}

impl<'turn, 'd, M> RootReady<'turn, 'd, M>
where
    M: modes::Mode<'d>,
{
    pub(crate) const fn is_root(&self) -> bool {
        matches!(self.root, ready::Readiness::Ready)
    }

    pub(crate) fn skip(self) -> Ready<'turn, 'd, M> {
        self.ready
    }
}

impl<'turn, 'app, 'd: 'app, D, S> RootReady<'turn, 'd, modes::App<'turn, 'app, 'd, D, S>>
where
    D: executor::raw::App<'d>,
{
    pub(crate) fn poll<P>(
        mut self,
        root: pin::Pin<&mut P>,
        wake: Target<'d>,
    ) -> (
        Ready<'turn, 'd, modes::App<'turn, 'app, 'd, D, S>>,
        task::Poll<P::Output>,
    )
    where
        P: root::Root<'d>,
    {
        let core = &mut self.ready.core;
        let output = P::poll(root::Context::new(
            root,
            wake,
            core.turn.turn().app(),
            core.driver.reborrow(),
        ));
        (self.skip(), output)
    }
}
